package com.credplatform.elasticsearch;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.ListIterator;
import java.util.Map;
import java.util.Map.Entry;
import java.util.Set;
import java.util.concurrent.Executor;
import java.util.stream.Collectors;

import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.apache.lucene.search.TotalHits;
import org.apache.lucene.search.TotalHits.Relation;
import org.elasticsearch.action.ActionListener;
import org.elasticsearch.action.ActionRequest;
import org.elasticsearch.action.ActionResponse;
import org.elasticsearch.action.search.SearchAction;
import org.elasticsearch.action.search.SearchRequest;
import org.elasticsearch.action.search.SearchResponse;
import org.elasticsearch.action.search.SearchTransportService;
import org.elasticsearch.action.support.ActionFilter;
import org.elasticsearch.action.support.ActionFilterChain;
import org.elasticsearch.common.document.DocumentField;
import org.elasticsearch.common.lucene.search.TopDocsAndMaxScore;
import org.elasticsearch.script.Script;
import org.elasticsearch.search.DocValueFormat;
import org.elasticsearch.search.SearchHit;
import org.elasticsearch.search.SearchHits;
import org.elasticsearch.search.fetch.QueryFetchSearchResult;
import org.elasticsearch.search.fetch.ShardFetchSearchRequest;
import org.elasticsearch.search.internal.ShardSearchRequest;
import org.elasticsearch.search.query.QuerySearchRequest;
import org.elasticsearch.search.query.QuerySearchResult;
import org.elasticsearch.search.sort.ScriptSortBuilder;
import org.elasticsearch.search.sort.ScriptSortBuilder.ScriptSortType;
import org.elasticsearch.search.sort.SortBuilder;
import org.elasticsearch.search.sort.SortBuilders;
import org.elasticsearch.search.sort.SortOrder;
import org.elasticsearch.tasks.Task;
import org.elasticsearch.transport.TransportChannel;
import org.elasticsearch.transport.TransportInterceptor;
import org.elasticsearch.transport.TransportRequest;
import org.elasticsearch.transport.TransportRequestHandler;
import org.elasticsearch.transport.TransportResponse;

import com.credplatform.elasticsearch.join.ClusterJoinCoordinator;
import com.credplatform.elasticsearch.join.CollectIndexContext;
import com.credplatform.elasticsearch.join.CollectIndexContextFactory;
import com.credplatform.elasticsearch.join.JoinClause;
import com.credplatform.elasticsearch.join.JoinSortFactory;
import com.credplatform.elasticsearch.join.JoinSortIndexContext;
import com.credplatform.elasticsearch.join.JoinSortTiebreak;
import com.credplatform.elasticsearch.util.QueryUtil;
import org.elasticsearch.search.builder.SearchSourceBuilder;
import org.elasticsearch.search.fetch.subphase.FetchSourceContext;

// intercept both the cluster level and the node level search requests
public class SearchInterceptor implements ActionFilter, TransportInterceptor {

    private static final Logger logger = LogManager.getLogger(SearchInterceptor.class);

    private CrossIndexJoinPlugin plugin;

    public SearchInterceptor(CrossIndexJoinPlugin plugin) {
        this.plugin = plugin;
    }

    @Override
    public int order() {
        return Integer.MIN_VALUE;
    }

    // original cluster level search request filter
    @Override
    public <Request extends ActionRequest, Response extends ActionResponse> void apply(
            Task task, String action, Request request, ActionListener<Response> originalListener,
            ActionFilterChain<Request, Response> chain) {

        ActionListener<Response> listener = originalListener;

        if (request instanceof SearchRequest) {
            try {

                SearchRequest searchRequest = (SearchRequest) request;

                if (!QueryUtil.hasJoinScripts(((SearchRequest) request).source())) {
                    chain.proceed(task, action, request, listener);
                    return;
                }

                String[] indices = searchRequest.indices();

                if (indices == null || indices.length == 0) {
                    throw new IllegalArgumentException(
                            "At least one index must be specified for join queries");
                }

                if (indices.length > 1) {
                    throw new IllegalArgumentException(
                            "Multiple indices for the search request are not supported when using join indexes");
                }

                SearchSourceBuilder source = searchRequest.source();

                // Run join filters as the native index_join query instead of the
                // join_filter script, so Lucene can lead with the points index when the join set
                // is selective. Same params, same collect; only the execution changes.
                if (source.query() != null && plugin.getComponents().joinSettings.rewriteScriptFilters()) {
                    source.query(QueryUtil.rewriteJoinScriptsToNative(source.query()));
                }

                // Break join-sort ties by join key. Before the execution context is
                // built, so every later reader of the script — cursor handling, the coordinator
                // collects, the shard requests — sees the same `sort`.
                JoinSortTiebreak.apply(source);

                QueryExecutionContext queryExecutionContext = new QueryExecutionContext(searchRequest);

                List<Script> joinScripts = queryExecutionContext.getAllJoinScripts();

                if (logger.isDebugEnabled()) {
                    final long startTime = System.currentTimeMillis();

                    listener = new ActionListener<Response>() {
                        @Override
                        public void onResponse(Response response) {
                            if (logger.isDebugEnabled()) {
                                logger.debug("Finished join based search request for UUID: {},index: {}, took: {} ms",
                                        queryExecutionContext.getUuid(),
                                        searchRequest.indices()[0],
                                        System.currentTimeMillis() - startTime);
                            }
                            originalListener.onResponse(response);
                        }

                        @Override
                        public void onFailure(Exception e) {
                            originalListener.onFailure(e);
                        }
                    };
                }

                validateJoinScripts(joinScripts);

                // need to adjust sorting to work with join index (also fixes the results offset
                // the cluster sort needs for sort_max_items)
                listener = handleSorting(searchRequest, listener, queryExecutionContext);

                QueryInfoExtBuilder ext = new QueryInfoExtBuilder(queryExecutionContext);

                // need to have access to global search offset and generate a unique UUID for
                // the search request we use it for caching in the searching phase
                source.ext(List.of(ext));

                // user might want to collect terms on cluster level (not only in the same shard
                // of primary): join filters and join sorts
                ClusterJoinCoordinator coordinator = new ClusterJoinCoordinator(plugin.getComponents(),
                        queryExecutionContext, searchRequest, ext);

                if (coordinator.hasWork()) {
                    final ActionListener<Response> fListener = listener;
                    coordinator.run().whenComplete((v, e) -> {
                        if (e == null) {
                            chain.proceed(task, action, request, fListener);
                        } else {
                            Throwable cause = e instanceof java.util.concurrent.CompletionException && e.getCause() != null
                                    ? e.getCause()
                                    : e;
                            logger.error("UUID " + queryExecutionContext.getUuid()
                                    + ": cluster join coordination failed", cause);
                            fListener.onFailure(cause instanceof Exception ? (Exception) cause : new Exception(cause));
                        }
                    });
                    return;
                }

            } catch (RuntimeException e) {
                if (!(e instanceof IllegalArgumentException)) {
                    logger.error("Error in SearchActionFilter", e);
                }
                throw e;
            }
        }
        chain.proceed(task, action, request, listener);
    }

    private void validateJoinScripts(List<Script> joinScripts) {
        Set<String> aliases = new HashSet<>();
        for (Script script : joinScripts) {
            String indexName = (String) script.getParams().get("index_name");
            if (indexName == null) {
                throw new IllegalArgumentException("Missing parameter [index_name] for join script");
            }
            String alias = QueryUtil.getScriptAlias(script);
            if (alias == null) {
                throw new IllegalArgumentException("Can`t identify [alias] for join script");
            }
            if (alias.startsWith("_")) {
                throw new IllegalArgumentException("Join alias '" + alias + "' cannot start with '_'");
            }
            if (alias.contains(":")) {
                throw new IllegalArgumentException("Join alias '" + alias + "' cannot contain ':'");
            }
            if (!aliases.add(alias)) {
                throw new IllegalArgumentException("Duplicate join alias found in join scripts: " + alias);

            }
        }
    }

    // intercept node level search request, here we need to set
    // QueryExecutionContext on thread context
    @Override
    public <T extends TransportRequest> TransportRequestHandler<T> interceptHandler(String action, Executor executor,
            boolean forceExecution, TransportRequestHandler<T> actualHandler) {
        if (action.startsWith(SearchAction.NAME)) {
            return (request, channel, task) -> {
                TransportRequestHandler<T> handler = actualHandler;

                ShardSearchRequest shardSearchRequest = null;
                ShardFetchSearchRequest shardFetchSearchRequest = null;

                boolean isSearchPhase = false;
                boolean isFetchPhase = false;

                if (request instanceof ShardSearchRequest) {
                    shardSearchRequest = (ShardSearchRequest) request;
                    // The DFS phase of a dfs_query_then_fetch search only gathers term
                    // statistics. It still parses the query (so it needs the context), but the
                    // primary-pruning sort work belongs to the query phase that follows.
                    isSearchPhase = !SearchTransportService.DFS_ACTION_NAME.equals(action);
                } else if (request instanceof QuerySearchRequest) {
                    // The query phase of a dfs_query_then_fetch search. It carries the
                    // shard request by reference rather than being one, so before this branch it
                    // ran with no QueryExecutionContext and every join clause failed the shard.
                    // The search service builds this phase's context from that same object, so
                    // a pruned copy of its source installed below is what the query runs.
                    shardSearchRequest = ((QuerySearchRequest) request).shardSearchRequest();
                    isSearchPhase = shardSearchRequest != null;
                } else if (request instanceof ShardFetchSearchRequest) {
                    shardFetchSearchRequest = (ShardFetchSearchRequest) request;
                    shardSearchRequest = shardFetchSearchRequest.getShardSearchRequest();
                    isFetchPhase = true;
                }

                if (shardSearchRequest != null) {
                    if (QueryUtil.hasJoinScripts(shardSearchRequest.source())) {

                        final long startTime = System.currentTimeMillis();

                        CrossIndexJoinPluginComponents components = plugin.getComponents();

                        ShardSearchRequest fShardSearchRequest = shardSearchRequest;
                        ShardFetchSearchRequest fShardFetchSearchRequest = shardFetchSearchRequest;

                        // set the query execution context in the thread context
                        QueryExecutionContext queryExecutionContext = QueryExecutionContext.set(
                                components.threadPool.getThreadContext(),
                                () -> new QueryExecutionContext(fShardSearchRequest, fShardFetchSearchRequest));

                        final ScriptSortBuilder clusterSort = queryExecutionContext.hasJoinSort()
                                ? queryExecutionContext.getClusterJoinSort()
                                : null;

                        if (queryExecutionContext.hasJoinSort() && clusterSort == null) {
                            // will use it to filter sort values, DON'T REMOVE THIS - it is used when
                            // creating collection context
                            queryExecutionContext.createOrGetPrimaryCollectIndexContext();
                        }

                        if (clusterSort != null) {
                            // The sorted page was computed by the coordinator. Register
                            // it before the sort scripts compile so they find it and never touch a
                            // local shard of the (unaligned) join index.
                            registerClusterSortContext(queryExecutionContext, clusterSort);
                        }

                        if (isSearchPhase) {
                            logger.trace("Executing search phase on UUID: {}, index: {}, shard: [{}]",
                                    queryExecutionContext.getUuid(),
                                    queryExecutionContext.getPrimaryIndexName(), shardSearchRequest.shardId().getId());

                            if (queryExecutionContext.hasJoinSort() && clusterSort == null) {
                                // might filter primary with the page sort values
                                handler = handleSortOnPrimary(handler, queryExecutionContext);
                            }
                        } else if (isFetchPhase) {
                            logger.trace("Executing fetch phase on UUID: {}, index: {}, shard: [{}]",
                                    queryExecutionContext.getUuid(),
                                    queryExecutionContext.getPrimaryIndexName(), shardSearchRequest.shardId().getId());
                        }

                        if (logger.isDebugEnabled()) {
                            final String phase = isSearchPhase ? "search" : isFetchPhase ? "fetch" : "dfs";
                            channel = new WrappedTransportChannel(channel) {
                                @Override
                                protected TransportResponse handleResponse(TransportResponse response)
                                        throws IOException {
                                    if (logger.isDebugEnabled()) {
                                        logger.debug(
                                                "Finished shard response for join based query on UUID: {}, index: {}, shard: [{}], phase: {}, took: {} ms",
                                                queryExecutionContext.getUuid(),
                                                queryExecutionContext.getPrimaryIndexName(),
                                                fShardSearchRequest.shardId().getId(), phase,
                                                System.currentTimeMillis() - startTime);
                                    }
                                    return super.handleResponse(response);
                                }
                            };
                        }

                        channel = handleShardResponse(channel, queryExecutionContext);
                    }
                }
                handler.messageReceived(request, channel, task);
            };
        }
        return actualHandler;
    }

    /**
     * Shard side of a {@code cluster_collect} join sort: install the coordinator's page as this
     * request's sort context, and — when the coordinator pruned the primary to that page — the
     * shard's true matched-document count so {@link #handleShardResponse} can restore total hits.
     */
    private void registerClusterSortContext(QueryExecutionContext queryExecutionContext,
            ScriptSortBuilder clusterSort) {
        final Script script = clusterSort.script();
        final Map<String, Object> params = script.getParams();
        final String alias = QueryUtil.getScriptAlias(params);
        final String indexName = (String) params.get(JoinClause.PARAM_INDEX_NAME);
        final String joinField = params.get(JoinClause.PARAM_JOIN_FIELD) != null
                ? params.get(JoinClause.PARAM_JOIN_FIELD).toString()
                : CollectIndexContext.DEFAULT_JOIN_FIELD;
        final String primaryField = QueryUtil.getScriptPrimaryJoinField(params);

        QueryInfoExtBuilder.SortPage page = queryExecutionContext.getClusterSortPage(alias);
        if (page == null) {
            throw new IllegalStateException("cluster_collect join sort [" + alias
                    + "] reached shard " + queryExecutionContext.getShardId() + " without a coordinator sort page");
        }

        FetchSourceContext fetchSource = null;
        if (params.get(JoinClause.PARAM_SOURCE) != null) {
            fetchSource = QueryUtil.getSearchSourceBuilder(null, null, params.get(JoinClause.PARAM_SOURCE),
                    plugin.getComponents().xContentRegistry).fetchSource();
        }

        final JoinSortIndexContext context = JoinSortIndexContext.prepopulated(alias, indexName, primaryField,
                joinField, fetchSource, page.entries, queryExecutionContext.getPageSize(),
                queryExecutionContext.getShardId(), params);
        queryExecutionContext.computeCollectIndexContext(alias, () -> context);

        if (page.full) {
            Long count = queryExecutionContext.getClusterPrimaryDocCount();
            if (count != null) {
                queryExecutionContext.setNumberOfResults(count);
            }
        }

        if (logger.isDebugEnabled()) {
            logger.debug("UUID {}: shard [{}] installed cluster sort page for alias {}: {} entries, full={}",
                    queryExecutionContext.getUuid(), queryExecutionContext.getShardId().getId(), alias,
                    page.entries.size(), page.full);
        }
    }

    private <T extends TransportRequest> TransportRequestHandler<T> handleSortOnPrimary(
            TransportRequestHandler<T> actualHandler, QueryExecutionContext queryExecutionContext) {
        List<ScriptSortBuilder> joinSortScripts = queryExecutionContext.getJoinSorts();

        if (joinSortScripts.isEmpty()) {
            return actualHandler;
        }

        boolean isJoinSortTheFirstSort = queryExecutionContext.getSorts().get(0) == joinSortScripts.get(0);

        final ScriptSortBuilder joinSortScriptBuilder = joinSortScripts.get(0);
        final Script joinSortScript = joinSortScriptBuilder.script();

        final CollectIndexContext primaryCollectIndexContext = queryExecutionContext
                .createOrGetPrimaryCollectIndexContext();

        final String indexName = (String) joinSortScript.getParams().get("index_name");

        final boolean disablePrimaryFiltering = joinSortScript.getParams()
                .get(JoinClause.PARAM_DISABLE_PRIMARY_FILTERING) instanceof Boolean
                && (Boolean) joinSortScript.getParams().get(JoinClause.PARAM_DISABLE_PRIMARY_FILTERING);

        // NOT an early return: the sort context must still be registered here with
        // sort_max_items = offset + page size. Left to the sort script, it was created with the
        // page size alone, so from page 2 on most keys fell outside the page and sorted last.
        if (disablePrimaryFiltering) {
            logger.debug("Disabled primary filtering for join sort of index {}", indexName);
        }

        final String alias = QueryUtil.getScriptAlias(joinSortScript);

        // we'll accumulate the sort max items starting from the first page
        long sortMaxItems = queryExecutionContext.getSortMaxItems();

        // the factory will also register the collect context on queryExecutionContext
        final CollectIndexContext sortCollectContext = new CollectIndexContextFactory(joinSortScriptBuilder.script(),
                true, queryExecutionContext,
                m -> m.put("sort_max_items", sortMaxItems))
                .createAndRegister();

        final String joinField = (String) joinSortScript.getParams().get("join_field");
        final String primaryField = (String) joinSortScript.getParams().get("primary_field");

        final Map<String, Object> params = new HashMap<>(Map.of(
                "alias", alias + ":sort_filter",
                "parent_context", sortCollectContext.alias));

        if (indexName != null) {
            params.put("index_name", indexName);
        }
        if (joinField != null) {
            params.put("join_field", joinField);
        }
        if (primaryField != null) {
            params.put("primary_field", primaryField);
        }

        return (request, channel, task) -> {
            // step 1: collect primary results
            primaryCollectIndexContext.collectAsync()
                    // step 2: compute sort
                    .thenApply(primary -> new int[] { primary.size(), sortCollectContext.collect().size() })
                    .whenComplete((counts, ex) -> {
                        try {
                            if (ex != null) {
                                logger.error("Error in handleSortFilteringOnPrimary: " + ex.getMessage(), ex);
                                return;
                            }

                            int sortSize = counts[1];

                            // we got a completed sorted page, we can filter the primary to have just the
                            // items from the sorted page
                            boolean prune = !disablePrimaryFiltering && isJoinSortTheFirstSort
                                    && sortMaxItems == sortSize;
                            if (prune) {
                                // On a COPY of the source. Shard requests that stay
                                // on the node are not serialized, so every local shard of one
                                // search holds the SAME SearchSourceBuilder: appending in place
                                // leaked this shard's page filter into its siblings' queries —
                                // filtering them by the wrong keys, and making a sibling's
                                // primary collect resolve through its own in-flight sort
                                // collect until index_join.collect_timeout.
                                ShardSearchRequest shardRequest = queryExecutionContext.getShardSearchRequest();
                                SearchSourceBuilder own = shardRequest.source().shallowCopy();
                                QueryUtil.appendScriptFilterToSourceBuilder(own, params);
                                shardRequest.source(own);
                            } else {
                                // nothing was removed from the hits: keep the shard's own total
                                // instead of the primary collect's count
                                queryExecutionContext.setNumberOfResults(-1);
                            }
                        } finally {
                            try {
                                actualHandler.messageReceived(request, channel, task);
                            } catch (Exception e) {
                                logger.error("Error in handleSortFilteringOnPrimary: " + e.getMessage(), e);
                            }
                        }
                    });
        };
    }

    private <Response extends ActionResponse> ActionListener<Response> handleSorting(SearchRequest searchRequest,
            ActionListener<Response> listener,
            QueryExecutionContext queryExecutionContext) {
        List<SortBuilder<?>> sorts = searchRequest.source().sorts();

        if (sorts == null || sorts.size() == 0) {
            // no join based sorting
            return listener;
        }

        if (queryExecutionContext.getJoinSortScripts().size() > 1) {
            throw new IllegalArgumentException("Multiple join sorts are not supported");
        }

        List<Script> joinSortScripts = queryExecutionContext.getJoinSortScripts();

        // don't need to adjust sorting
        if (joinSortScripts.isEmpty()) {
            return listener;
        }

        Script joinSortScript = joinSortScripts.get(0);
        String joinSortAlias = QueryUtil.getScriptAlias(joinSortScript);

        // enforce tracking total hits, as we`ll need to count primary results anyway
        searchRequest.source().trackTotalHits(true);

        Object[] originalSearchAfter = searchRequest.source().searchAfter();

        List<SortBuilder<?>> sortBuilders = searchRequest.source().sorts();

        adjustSearchAfter(searchRequest, sortBuilders, joinSortScripts);

        List<SortBuilder<?>> expandedSorts = expandJoinSortFields(searchRequest);

        String[] mainSortAlias = new String[expandedSorts.size()];
        String[] sortToAlias = new String[expandedSorts.size()];

        for (int i = 0; i < expandedSorts.size(); i++) {
            SortBuilder<?> s = expandedSorts.get(i);
            if (QueryUtil.isScriptSort(s)) {
                String alias = QueryUtil.getScriptAlias((ScriptSortBuilder) s);
                if (QueryUtil.containsScriptSortParameter(s, "sort_position")) {
                    sortToAlias[i] = alias;
                } else {
                    mainSortAlias[i] = alias;
                }
            }
        }

        long cursorResultsOffset = getResultsOffset(sortBuilders, originalSearchAfter);

        if (cursorResultsOffset == 0 && searchRequest.source().from() > 0) {
            // `from`/`size` offset paging. The sort page has to cover offset + page size —
            // the same rule the search_after cursor encodes — otherwise `sort_max_items`
            // collapses to the page size, only the top `size` join-index rows are collected,
            // and every page after the first comes back empty. The page is offset + size
            // DISTINCT join keys (SearchUtil.collectSorted), not rows: every collected key has a
            // primary document, so that always covers the page, while offset + size rows did not
            // once a key had several join-index rows.
            cursorResultsOffset = searchRequest.source().from();
        }

        final long globalResultsOffset = cursorResultsOffset;

        queryExecutionContext.setResultsOffset(globalResultsOffset);

        // AFTER the offset is known. Read before it, this is just the page size — the cap
        // below never trips however deep the page, and `_can_search_after` promises a next
        // page that then throws on the limit the coordinator computes correctly from the
        // ext-carried offset.
        final long sortMaxItems = queryExecutionContext.getSortMaxItems();

        long sortMaxItemsLimit = 10_000;

        if (joinSortScript.getParams().get("sort_max_items_limit") instanceof Number) {
            sortMaxItemsLimit = ((Number) joinSortScript.getParams().get("sort_max_items_limit")).longValue();
        }

        if (sortMaxItemsLimit != -1 && sortMaxItems > sortMaxItemsLimit) {
            throw new IllegalArgumentException(
                    "Can't paginate after the sort max items limit [" + sortMaxItemsLimit + "]");
        }

        final long fSortMaxItemsLimit = sortMaxItemsLimit;

        // to adjust sorting parameter on each hit
        return new ActionListener<Response>() {
            @SuppressWarnings("unchecked")
            @Override
            public void onResponse(Response response) {
                if (response instanceof SearchResponse) {
                    SearchResponse searchResponse = (SearchResponse) response;
                    SearchHits searchHits = searchResponse.getHits();
                    if (searchHits != null && searchHits.getHits() != null) {
                        long globalPosition = globalResultsOffset + 1;
                        long totalResults = searchHits.getTotalHits() != null ? searchHits.getTotalHits().value : 0;
                        for (SearchHit hit : searchHits.getHits()) {

                            DocumentField sortDocField = hit.getDocumentFields().get(joinSortAlias);

                            if (sortDocField != null) {
                                final boolean canSearchAfter = fSortMaxItemsLimit == -1 || (globalPosition
                                        + sortMaxItems <= fSortMaxItemsLimit);
                                hit.setDocumentField(joinSortAlias,
                                        new DocumentField(sortDocField.getName(),
                                                sortDocField.getValues().stream()
                                                        .map(m -> (Map<String, Object>) m)
                                                        .map(m -> {
                                                            m.put("_can_search_after", canSearchAfter);
                                                            return m;
                                                        }).collect(Collectors.toList())));
                            }

                            Object[] originalSortValues = hit.getSortValues();
                            if (originalSortValues != null) {
                                int n = originalSortValues.length;
                                Object[] sortValues = new Object[n - joinSortScripts.size()];
                                int k = 0;
                                for (int i = 0; i < n; i++) {
                                    Object v = originalSortValues[i];

                                    if (mainSortAlias[i] != null) {
                                        continue; // remove the join sort value (always the same)
                                    } else if (sortToAlias[i] != null) {
                                        // DocumentField docField = hit.field(sortToAlias[i]);
                                        // Map<String, Object> docInfo = docField != null && docField.getValues() !=
                                        // null
                                        // && !docField.getValues().isEmpty()
                                        // ? (Map<String, Object>) docField.getValues().get(0)
                                        // : null;
                                        // Object shardId = docInfo != null ? docInfo.get("_shard_id") : "";
                                        // Object sortDocId = docInfo != null ? docInfo.get("_sort_doc_id") : "";
                                        sortValues[k++] = v + ":" + globalPosition + ":" + totalResults;// + ":" +
                                                                                                        // shardId+ ":"
                                                                                                        // + sortDocId;
                                    } else {
                                        // regular sort (not join sort)
                                        sortValues[k++] = v;
                                    }
                                }
                                DocValueFormat[] formats = new DocValueFormat[sortValues.length];
                                Arrays.fill(formats, DocValueFormat.RAW);
                                hit.sortValues(sortValues, formats);
                            }
                            globalPosition++;
                        }
                    }
                }
                listener.onResponse(response);
            }

            @Override
            public void onFailure(Exception e) {
                listener.onFailure(e);
            }

        };
    }

    private long getResultsOffset(List<SortBuilder<?>> sorts, Object[] searchAfter) {
        if (sorts == null) {
            return 0L;
        }
        for (int i = 0; i < sorts.size(); i++) {
            SortBuilder<?> s = sorts.get(i);
            if (QueryUtil.isScriptSort(s)) {
                if (searchAfter != null && searchAfter[i] instanceof String) {
                    String[] p = searchAfter[i].toString().split(":");
                    if (p.length >= 3) {
                        return Long.parseLong(JoinSortFactory.MISSING_SORT_VALUE.equals(p[0]) ? p[1] : p[2]);
                    } else if (p.length >= 2) {
                        return Long.parseLong(p[1]);
                    }
                }
            }
        }
        return 0L;
    }

    /**
     * A {@code search_after} cursor issued before {@link JoinSortTiebreak} existed carries one
     * value fewer than the sort now has: none for the appended join-key tiebreak. Rejecting it
     * would fail every page-2 request in flight across the upgrade, so it gets the lowest
     * possible tiebreak instead — the empty string, which every encoded key sorts after. That
     * page restarts at the start of the cursor's tie group (some rows repeat once); every later
     * cursor is a new one and pages exactly.
     */
    @SuppressWarnings("unchecked")
    static Object[] padLegacyCursor(Object[] searchAfter, List<SortBuilder<?>> sortBuilders) {
        if (searchAfter == null || sortBuilders == null) {
            return searchAfter;
        }
        int expected = 0;
        int tiebreakSlot = -1;
        for (SortBuilder<?> sort : sortBuilders) {
            if (QueryUtil.isScriptSort(sort)) {
                Map<String, Object> params = ((ScriptSortBuilder) sort).script().getParams();
                if (!(params.get("sort") instanceof List)) {
                    return searchAfter; // JoinSortFactory rejects it with the proper message
                }
                int fields = ((List<Map<String, Object>>) params.get("sort")).size();
                if (JoinSortTiebreak.wasAdded(params)) {
                    tiebreakSlot = expected + fields - 1;
                }
                expected += fields;
            } else {
                expected++;
            }
        }
        if (tiebreakSlot < 0 || searchAfter.length != expected - 1) {
            return searchAfter;
        }
        Object[] padded = new Object[expected];
        System.arraycopy(searchAfter, 0, padded, 0, tiebreakSlot);
        padded[tiebreakSlot] = "";
        System.arraycopy(searchAfter, tiebreakSlot, padded, tiebreakSlot + 1, searchAfter.length - tiebreakSlot);
        return padded;
    }

    @SuppressWarnings("unchecked")
    private Object[] adjustSearchAfter(SearchRequest searchRequest, List<SortBuilder<?>> sortBuilders,
            List<Script> joinSortScripts) {
        Object[] searchAfter = padLegacyCursor(searchRequest.source().searchAfter(), sortBuilders);

        if (searchAfter != null) {
            Object[] adjustedSearchAfter = new Object[searchAfter.length + joinSortScripts.size()];

            int offset = 0;

            for (int i = 0; i < sortBuilders.size(); i++) {
                SortBuilder<?> sort = sortBuilders.get(i);
                if (QueryUtil.isScriptSort(sort)) {
                    boolean isNaN = "NaN".equals(searchAfter[i])
                            || searchAfter[i].toString().startsWith(JoinSortFactory.MISSING_SORT_VALUE);
                    // add the value for the join sort script (always the same)
                    adjustedSearchAfter[i] = isNaN ? "NaN" : 0;

                    Script script = ((ScriptSortBuilder) sort).script();
                    List<Map<String, String>> sorts = (List<Map<String, String>>) script.getParams().get("sort");

                    // strip suffix for being able to compare
                    for (int j = i; j < i + sorts.size(); j++) {
                        String v = searchAfter[j].toString();
                        String[] s = v.split(":");
                        if (s.length >= 2) {
                            adjustedSearchAfter[j + 1] = JoinSortFactory.MISSING_SORT_VALUE.equals(s[0])
                                    ? s[0]
                                    : s[0] + ":" + s[1];
                        } else if (v.isEmpty()) {
                            adjustedSearchAfter[j + 1] = v; // padded by padLegacyCursor
                        }
                    }
                    offset += sorts.size(); // the possible next join sort
                } else {
                    // regular sort search_after
                    adjustedSearchAfter[i + offset] = searchAfter[i + Math.max(0, offset - 1)];
                }
            }
            searchRequest.source().searchAfter(adjustedSearchAfter);
            return adjustedSearchAfter;
        }
        return searchAfter;
    }

    @SuppressWarnings("unchecked")
    private List<SortBuilder<?>> expandJoinSortFields(SearchRequest searchRequest) {
        List<SortBuilder<?>> sorts = new ArrayList<>(searchRequest.source().sorts());

        ListIterator<SortBuilder<?>> sortIterator = sorts.listIterator();

        while (sortIterator.hasNext()) {
            SortBuilder<?> sort = sortIterator.next();

            // expanding for individual sorting fields
            if (QueryUtil.isScriptSort(sort)) {
                sortIterator.remove();

                Script script = ((ScriptSortBuilder) sort).script();

                // the original sort is always ASC and NUMBER
                sortIterator.add(SortBuilders
                        .scriptSort(script, ScriptSortType.NUMBER)
                        .order(SortOrder.ASC));

                // expand each field in the join sort script as a additional sorting field
                // (handle tiebreaker in multi shards)
                int sortPosition = 0;

                List<Map<String, Object>> requestSorts = ((List<Map<String, Object>>) script.getParams().get("sort"));

                if (requestSorts == null || requestSorts.isEmpty()) {
                    throw new IllegalArgumentException("Missing or invalid parameter [sort] on script sort");
                }

                for (Map<String, Object> m : requestSorts) {
                    Entry<String, Object> e = m.entrySet().iterator().next();

                    String sortField = e.getKey();
                    String sortOrder = "asc";

                    // handle complex sorting, like nested sorting
                    if (e.getValue() instanceof String) {
                        sortOrder = (String) e.getValue();
                    } else if (e.getValue() instanceof Map) {
                        Object order = ((Map<String, Object>) e.getValue()).get("order");
                        if (order instanceof String) {
                            sortOrder = (String) order;
                        }
                    }

                    Map<String, Object> params = new HashMap<>(script.getParams());
                    params.put("sort_field", sortField);
                    params.put("sort_position", sortPosition++);

                    // we'll encode the sort value as a string
                    sortIterator.add(SortBuilders
                            .scriptSort(QueryUtil.enrichScript(script, p -> params), ScriptSortType.STRING)
                            .order(SortOrder.fromString(sortOrder)));
                }
            }
        }
        searchRequest.source().sort(sorts);

        return sorts;
    }

    private TransportChannel handleShardResponse(TransportChannel delegate,
            QueryExecutionContext queryExecutionContext) {
        return new WrappedTransportChannel(delegate) {
            @Override
            protected TransportResponse handleResponse(TransportResponse response) throws IOException {
                if ((response instanceof QuerySearchResult || response instanceof QueryFetchSearchResult)
                        && queryExecutionContext.hasJoinSort()) {
                    // recover original number of results, as it might have been changed by join
                    // sort pruning
                    QuerySearchResult querySearchResult = response instanceof QueryFetchSearchResult
                            ? ((QueryFetchSearchResult) response).queryResult()
                            : (QuerySearchResult) response;

                    TopDocsAndMaxScore topDocs = querySearchResult.topDocs();

                    long numberOfResults = queryExecutionContext.getNumberOfResults();

                    if (numberOfResults != -1L) {
                        long previousCount = topDocs.topDocs.totalHits != null
                                && topDocs.topDocs.totalHits.relation == Relation.EQUAL_TO
                                        ? topDocs.topDocs.totalHits.value
                                        : -1;

                        if (previousCount != queryExecutionContext.getNumberOfResults()) {
                            logger.trace("Changing number of results of index: {}, shard: [{}] from {} to {}",
                                    queryExecutionContext.getPrimaryIndexName(),
                                    queryExecutionContext.getShardId().getId(),
                                    previousCount,
                                    numberOfResults);
                        }

                        topDocs.topDocs.totalHits = new TotalHits(queryExecutionContext.getNumberOfResults(),
                                Relation.EQUAL_TO);
                    }
                }
                return super.handleResponse(response);
            }
        };
    }

    private static class WrappedTransportChannel implements TransportChannel {
        private final TransportChannel delegate;

        public WrappedTransportChannel(TransportChannel delegate) {
            this.delegate = delegate;
        }

        @Override
        public String getProfileName() {
            return this.delegate.getProfileName();
        }

        @Override
        public String getChannelType() {
            return this.delegate.getChannelType();
        }

        @Override
        public void sendResponse(TransportResponse response) throws IOException {
            this.handleResponse(response);
            this.delegate.sendResponse(response);
        }

        @Override
        public void sendResponse(Exception exception) throws IOException {
            this.delegate.sendResponse(exception);
        }

        protected TransportResponse handleResponse(TransportResponse response) throws IOException {
            return response;
        }
    }
}
