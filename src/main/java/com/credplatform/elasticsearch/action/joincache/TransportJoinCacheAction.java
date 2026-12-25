package com.credplatform.elasticsearch.action.joincache;

import java.io.IOException;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import org.elasticsearch.action.FailedNodeException;
import org.elasticsearch.action.support.ActionFilters;
import org.elasticsearch.action.support.nodes.TransportNodesAction;
import org.elasticsearch.cluster.node.DiscoveryNode;
import org.elasticsearch.cluster.service.ClusterService;
import org.elasticsearch.common.inject.Inject;
import org.elasticsearch.common.io.stream.StreamInput;
import org.elasticsearch.tasks.Task;
import org.elasticsearch.threadpool.ThreadPool;
import org.elasticsearch.transport.TransportService;

import com.credplatform.elasticsearch.CrossIndexJoinPluginComponents;
import com.credplatform.elasticsearch.join.JoinSegmentCache;
import com.credplatform.elasticsearch.join.JoinTermsCache;

public class TransportJoinCacheAction
        extends TransportNodesAction<JoinCacheNodesRequest, JoinCacheNodesResponse, JoinCacheNodeRequest, JoinCacheNodeResponse> {

    private final ClusterService clusterService;

    @Inject
    public TransportJoinCacheAction(ThreadPool threadPool, ClusterService clusterService,
            TransportService transportService, ActionFilters actionFilters) {
        super(JoinCacheAction.NAME, threadPool, clusterService, transportService, actionFilters,
                JoinCacheNodesRequest::new, JoinCacheNodeRequest::new,
                threadPool.executor(ThreadPool.Names.MANAGEMENT));
        this.clusterService = clusterService;
    }

    @Override
    protected JoinCacheNodesResponse newResponse(JoinCacheNodesRequest request, List<JoinCacheNodeResponse> responses,
            List<FailedNodeException> failures) {
        return new JoinCacheNodesResponse(clusterService.getClusterName(), responses, failures);
    }

    @Override
    protected JoinCacheNodeRequest newNodeRequest(JoinCacheNodesRequest request) {
        return new JoinCacheNodeRequest(request);
    }

    @Override
    protected JoinCacheNodeResponse newNodeResponse(StreamInput in, DiscoveryNode node) throws IOException {
        return new JoinCacheNodeResponse(in);
    }

    @Override
    protected JoinCacheNodeResponse nodeOperation(JoinCacheNodeRequest request, Task task) {
        JoinTermsCache cache = CrossIndexJoinPluginComponents.getInstance().joinTermsCache;
        JoinSegmentCache segmentCache = CrossIndexJoinPluginComponents.getInstance().joinSegmentCache;
        DiscoveryNode local = clusterService.localNode();

        int invalidated = 0;
        if (request.isInvalidate()) {
            if (request.getKey() != null) {
                invalidated = cache.invalidateKey(request.getKey());
            } else if (request.getIndex() != null) {
                invalidated = cache.invalidateIndex(request.getIndex());
            } else {
                invalidated = cache.invalidateAll();
            }
            // A scoped invalidation cannot select the derived per-segment entries (they are keyed
            // by content hash, not by index), and it does not need to: a changed set changes the
            // hash, so those entries are unreachable and age out. An unscoped DELETE means "free
            // the memory", so it drops them now.
            if (request.getKey() == null && request.getIndex() == null) {
                invalidated += segmentCache.clear();
            }
        }

        long now = System.currentTimeMillis();
        List<Map<String, Object>> entries = new ArrayList<>();
        for (JoinTermsCache.Entry e : cache.entries()) {
            if (request.getKey() != null && !request.getKey().equals(e.key)) {
                continue;
            }
            if (request.getIndex() != null && !request.getIndex().equals(e.indexName)
                    && !e.indexUuids.contains(request.getIndex())) {
                continue;
            }
            Map<String, Object> m = new LinkedHashMap<>();
            m.put("key", e.key);
            m.put("index", e.indexName);
            m.put("index_uuids", e.indexUuids);
            m.put("join_field", e.joinField);
            m.put("terms", e.terms.size());
            m.put("bytes", e.bytes);
            m.put("hits", e.hits());
            m.put("origin", e.origin);
            m.put("age_ms", Math.max(0, now - e.createdAtMillis));
            m.put("idle_ms", Math.max(0, now - e.lastAccessMillis()));
            m.put("expires_in_ms", e.expiresAtMillis == Long.MAX_VALUE ? -1 : Math.max(0, e.expiresAtMillis - now));
            m.put("query", e.queryJson.length() > 2000 ? e.queryJson.substring(0, 2000) + "…" : e.queryJson);
            entries.add(m);
        }

        JoinTermsCache.Stats s = cache.stats();
        Map<String, Object> stats = new LinkedHashMap<>();
        stats.put("entries", s.entries);
        stats.put("bytes", s.bytes);
        stats.put("max_bytes", s.maxBytes);
        stats.put("hits", s.hits);
        stats.put("misses", s.misses);
        stats.put("evictions", s.evictions);
        stats.put("expirations", s.expirations);
        stats.put("invalidations", s.invalidations);

        JoinSegmentCache.Stats seg = segmentCache.stats();
        Map<String, Object> segStats = new LinkedHashMap<>();
        segStats.put("entries", seg.entries);
        segStats.put("bytes", seg.bytes);
        segStats.put("max_bytes", seg.maxBytes);
        segStats.put("hits", seg.hits);
        segStats.put("misses", seg.misses);
        segStats.put("evictions", seg.evictions);
        segStats.put("segments_dropped", seg.segmentsDropped);
        // How often a join ran as a confirmer behind a cheaper clause, where materialising the
        // segment would have cost more than the query itself. Expected to be non-zero.
        segStats.put("skipped_not_leading", seg.skippedNotLeading);
        stats.put("segment_cache", segStats);

        return new JoinCacheNodeResponse(local, entries, stats, invalidated);
    }
}
