package com.credplatform.elasticsearch.rest;

import java.util.List;

import org.elasticsearch.client.internal.node.NodeClient;
import org.elasticsearch.rest.BaseRestHandler;
import org.elasticsearch.rest.RestRequest;
import org.elasticsearch.rest.action.RestToXContentListener;

import com.credplatform.elasticsearch.action.joincache.JoinCacheAction;
import com.credplatform.elasticsearch.action.joincache.JoinCacheNodesRequest;

/**
 * The join cache's operator surface.
 *
 * <pre>
 * GET    /_index_join/cache                 list every node's cached join-key sets + stats
 * GET    /_index_join/cache?index=X         ... only sets collected from index/alias/UUID X
 * DELETE /_index_join/cache                 invalidate everything, on every node
 * DELETE /_index_join/cache?index=X         invalidate sets collected from X
 * DELETE /_index_join/cache?key=K           invalidate one key
 * </pre>
 *
 * <p>Call the DELETE after an incremental ingest into a join index: the cache keys on index
 * UUID, so rebuilding an index and moving its alias invalidates itself, but in-place writes do not.
 */
public class RestJoinCacheAction extends BaseRestHandler {

    @Override
    public List<Route> routes() {
        return List.of(
                new Route(RestRequest.Method.GET, "/_index_join/cache"),
                new Route(RestRequest.Method.DELETE, "/_index_join/cache"));
    }

    @Override
    public String getName() {
        return "index_join_cache_action";
    }

    @Override
    protected RestChannelConsumer prepareRequest(RestRequest request, NodeClient client) {
        boolean invalidate = request.method() == RestRequest.Method.DELETE;
        String index = request.param("index");
        String key = request.param("key");
        JoinCacheNodesRequest nodesRequest = new JoinCacheNodesRequest(invalidate, index, key);
        return channel -> client.execute(JoinCacheAction.INSTANCE, nodesRequest,
                new RestToXContentListener<>(channel));
    }
}
