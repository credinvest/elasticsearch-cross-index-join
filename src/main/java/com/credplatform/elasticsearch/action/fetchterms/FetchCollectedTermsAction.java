package com.credplatform.elasticsearch.action.fetchterms;

import org.elasticsearch.action.ActionType;

/** Node-to-node: hand me the collected join-key set you hold under this cache key. */
public class FetchCollectedTermsAction extends ActionType<FetchCollectedTermsResponse> {

    public static final FetchCollectedTermsAction INSTANCE = new FetchCollectedTermsAction();
    public static final String NAME = "indices:data/read/index_join/fetch_collected_terms";

    private FetchCollectedTermsAction() {
        super(NAME, FetchCollectedTermsResponse::new);
    }
}
