package com.credplatform.elasticsearch.action.joincache;

import org.elasticsearch.action.ActionType;

/** List or invalidate the per-node collected-join-terms cache, on every node. */
public class JoinCacheAction extends ActionType<JoinCacheNodesResponse> {

    public static final JoinCacheAction INSTANCE = new JoinCacheAction();
    public static final String NAME = "cluster:admin/index_join/join_cache";

    private JoinCacheAction() {
        super(NAME, JoinCacheNodesResponse::new);
    }
}
