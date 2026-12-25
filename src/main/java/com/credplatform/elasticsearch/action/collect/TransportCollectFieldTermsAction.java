package com.credplatform.elasticsearch.action.collect;

import java.io.IOException;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.atomic.AtomicReferenceArray;

import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.elasticsearch.ExceptionsHelper;
import org.elasticsearch.action.support.ActionFilters;
import org.elasticsearch.action.NoShardAvailableActionException;
import org.elasticsearch.action.support.DefaultShardOperationFailedException;
import org.elasticsearch.action.support.broadcast.TransportBroadcastAction;
import org.elasticsearch.cluster.ClusterState;
import org.elasticsearch.cluster.block.ClusterBlockException;
import org.elasticsearch.cluster.block.ClusterBlockLevel;
import org.elasticsearch.cluster.metadata.IndexNameExpressionResolver;
import org.elasticsearch.cluster.routing.IndexRoutingTable;
import org.elasticsearch.cluster.routing.GroupShardsIterator;
import org.elasticsearch.cluster.routing.ShardIterator;
import org.elasticsearch.cluster.routing.ShardRouting;
import org.elasticsearch.cluster.service.ClusterService;
import org.elasticsearch.common.inject.Inject;
import org.elasticsearch.common.io.stream.StreamInput;
import org.elasticsearch.common.util.concurrent.ThreadContext;
import org.elasticsearch.index.query.QueryBuilder;
import org.elasticsearch.index.shard.ShardId;
import org.elasticsearch.indices.IndicesService;
import org.elasticsearch.tasks.Task;
import org.elasticsearch.threadpool.ThreadPool;
import org.elasticsearch.transport.TransportService;

import com.credplatform.elasticsearch.CrossIndexJoinPluginComponents;
import com.credplatform.elasticsearch.QueryExecutionContext;
import com.credplatform.elasticsearch.collector.Collected;
import com.credplatform.elasticsearch.collector.SortedTerm;
import com.credplatform.elasticsearch.collector.SortingIndexCollector;
import com.credplatform.elasticsearch.join.CollectIndexContext;
import com.credplatform.elasticsearch.join.CollectIndexContextFactory;
import com.credplatform.elasticsearch.util.QueryUtil;
import com.credplatform.elasticsearch.util.SortValueEncoder;

public class TransportCollectFieldTermsAction
        extends
        TransportBroadcastAction<CollectFieldTermsRequest, CollectFieldTermsResponse, CollectFieldTermsShardRequest, CollectFieldTermsShardResponse> {

    private static final Logger logger = LogManager.getLogger(TransportCollectFieldTermsAction.class);

    @Inject
    public TransportCollectFieldTermsAction(ClusterService clusterService, TransportService transportService,
            ActionFilters actionFilters, IndexNameExpressionResolver resolver,
            IndicesService indicesService) {
        super(CollectFieldTermsAction.NAME, clusterService, transportService, actionFilters, resolver,
                CollectFieldTermsRequest::new,
                CollectFieldTermsShardRequest::new,
                transportService.getThreadPool().executor(ThreadPool.Names.SEARCH_WORKER));
    }

    @Override
    protected CollectFieldTermsShardRequest newShardRequest(int numShards, ShardRouting shard,
            CollectFieldTermsRequest request) {
        return new CollectFieldTermsShardRequest(shard.shardId(), request);
    }

    @Override
    protected CollectFieldTermsShardResponse readShardResponse(StreamInput in) throws IOException {
        return new CollectFieldTermsShardResponse(in);
    }

    @Override
    protected CollectFieldTermsShardResponse shardOperation(CollectFieldTermsShardRequest shardRequest, Task task)
            throws IOException {
        ShardId shardId = shardRequest.shardId();

        Map<String, Object> collectParams = new HashMap<>(shardRequest.getCollectParams());
        collectParams.put("page_size", 0);

        boolean sorted = shardRequest.isCollectSorted();
        Map<String, Collected> presetSets = shardRequest.getPresetSets();

        CrossIndexJoinPluginComponents components = CrossIndexJoinPluginComponents.getInstance();
        ThreadContext threadContext = components.threadPool.getThreadContext();

        // A collect whose QUERY itself contains join clauses needs a QueryExecutionContext on
        // the thread: JoinQueryBuilder.doToQuery() reads it unconditionally and has no fallback.
        // Stashed UNCONDITIONALLY, not only when preset sets arrive — the cluster-sort primary
        // collect runs the primary index's own query, and that query can carry a plain
        // (non-cluster) join clause that resolves by collecting locally, with no preset at all. Preset sets — filters the
        // coordinator already collected cluster-wide — are registered so those clauses resolve
        // without collecting again here.
        try (ThreadContext.StoredContext ignored = threadContext.stashContext()) {
            QueryBuilder query = QueryUtil.parseJoinQuery(collectParams);
            QueryExecutionContext queryExecutionContext = new QueryExecutionContext(
                    shardId.getIndex().getName(), query, shardId);
            for (Map.Entry<String, Collected> e : presetSets.entrySet()) {
                queryExecutionContext.presetCollectedTerms(e.getKey(), e.getValue());
            }
            QueryExecutionContext.set(threadContext, () -> queryExecutionContext);

            CollectIndexContext collectIndexContext = new CollectIndexContextFactory(collectParams, sorted, shardId)
                    .create();

            collectIndexContext.collect();

            List<SortedTerm> sortedTerms = sorted && collectIndexContext.getCollector() instanceof SortingIndexCollector
                    ? ((SortingIndexCollector) collectIndexContext.getCollector())
                            .sortedEntries(collectIndexContext.getFetchSource())
                    : List.of();

            return new CollectFieldTermsShardResponse(shardId, collectIndexContext.getAlias(),
                    collectIndexContext.getIndexName(),
                    collectIndexContext.getFieldName(),
                    collectIndexContext.getCollector().toBitmap(),
                    collectIndexContext.getMatchedDocs(),
                    sortedTerms);
        }
    }

    @Override
    protected CollectFieldTermsResponse newResponse(CollectFieldTermsRequest request,
            AtomicReferenceArray<?> shardsResponses, ClusterState clusterState) {
        int successfulShards = 0;
        final List<DefaultShardOperationFailedException> shardFailures = new ArrayList<>();
        final List<Collected> parts = new ArrayList<>();
        final Map<Integer, Long> shardDocCounts = new HashMap<>();
        final List<List<SortedTerm>> sortedParts = new ArrayList<>();
        final Set<String> seen = new HashSet<>();
        int unanswered = 0;
        for (int i = 0; i < shardsResponses.length(); i++) {
            final Object r = shardsResponses.get(i);
            if (r instanceof CollectFieldTermsShardResponse resp) {
                ++successfulShards;
                seen.add(resp.getShardId().getIndexName() + "#" + resp.getShardId().id());
                parts.add(Collected.from(resp.getTerms()));
                shardDocCounts.put(resp.getShardId().getId(), resp.getDocCount());
                if (!resp.getSorted().isEmpty()) {
                    sortedParts.add(resp.getSorted());
                }
            } else if (r instanceof DefaultShardOperationFailedException e) {
                seen.add(e.index() + "#" + e.shardId());
                shardFailures.add(e);
            } else if (r instanceof Exception e) {
                DefaultShardOperationFailedException failure = new DefaultShardOperationFailedException(
                        ExceptionsHelper.convertToElastic(e));
                seen.add(failure.index() + "#" + failure.shardId());
                shardFailures.add(failure);
            } else if (r == null) {
                // TransportBroadcastAction does not record a shard-not-available failure (with
                // includeEmpty, a primary that is not active), it leaves the slot empty. It is
                // still a shard whose keys are missing; named after the loop.
                unanswered++;
            } else {
                assert false : "unknown response [" + r + "]";
                throw new IllegalStateException("unknown response [" + r + "]");
            }
        }

        if (unanswered > 0) {
            shardFailures.addAll(unansweredShards(clusterState, request, seen, unanswered));
        }

        List<SortedTerm> merged = List.of();
        if (request.isCollectSorted()) {
            int limit = request.getSortMaxItems() > 0 ? request.getSortMaxItems() : Integer.MAX_VALUE;
            merged = SortValueEncoder.merge(sortedParts, SortValueEncoder.descending(request.getSorts()), limit);
            if (logger.isDebugEnabled()) {
                logger.debug("Merged sorted collect for alias {} on {}: {} shard pages -> {} entries (limit {})",
                        request.getAlias(), request.getIndexName(), sortedParts.size(), merged.size(), limit);
            }
        }

        return new CollectFieldTermsResponse(shardsResponses.length(), successfulShards, shardFailures.size(),
                shardFailures, request.getAlias(), request.getIndexName(), request.getFieldName(),
                Collected.union(parts), shardDocCounts, merged);
    }

    /**
     * One failure per shard of the collected indices that neither answered nor recorded a failure
     * ({@code unanswered} of them), with its primary's routing state. Matched by shard id, since
     * an empty slot carries none: a primary not active, or active on a node that did not answer.
     */
    private List<DefaultShardOperationFailedException> unansweredShards(ClusterState clusterState,
            CollectFieldTermsRequest request, Set<String> seen, int unanswered) {
        List<DefaultShardOperationFailedException> failures = new ArrayList<>();
        for (String index : indexNameExpressionResolver.concreteIndexNames(clusterState, request)) {
            IndexRoutingTable routing = clusterState.routingTable().index(index);
            for (int s = 0; routing != null && s < routing.size() && failures.size() < unanswered; s++) {
                if (seen.contains(index + "#" + s)) {
                    continue;
                }
                ShardRouting primary = routing.shard(s).primaryShard();
                String state = primary.active()
                        ? "STARTED on node [" + primary.currentNodeId() + "], which did not answer"
                        : String.valueOf(primary.state());
                failures.add(new DefaultShardOperationFailedException(index, s,
                        new NoShardAvailableActionException(primary.shardId(), "primary is " + state)));
            }
        }
        while (failures.size() < unanswered) {
            failures.add(new DefaultShardOperationFailedException(new NoShardAvailableActionException(null,
                    "no active primary answered for one shard of " + request.getIndexName())));
        }
        return failures;
    }

    @Override
    protected GroupShardsIterator<ShardIterator> shards(ClusterState clusterState, CollectFieldTermsRequest request,
            String[] concreteIndices) {
        // includeEmpty: a primary that is not active (its node restarting, say, and no replica)
        // becomes a failed shard instead of silently leaving the collect, so the
        // response says the set is incomplete (CollectFieldTermsResponse#incompleteReason).
        return clusterState.routingTable().activePrimaryShardsGrouped(concreteIndices, true);
    }

    @Override
    protected ClusterBlockException checkGlobalBlock(ClusterState state, CollectFieldTermsRequest request) {
        return state.blocks().globalBlockedException(ClusterBlockLevel.READ);
    }

    @Override
    protected ClusterBlockException checkRequestBlock(ClusterState state, CollectFieldTermsRequest request,
            String[] concreteIndices) {
        return state.blocks().indicesBlockedException(ClusterBlockLevel.READ, concreteIndices);
    }
}
