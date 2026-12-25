package com.credplatform.elasticsearch.action.collect;

import org.elasticsearch.action.ActionType;

public class CollectFieldTermsAction extends ActionType<CollectFieldTermsResponse> {

    public static final CollectFieldTermsAction INSTANCE = new CollectFieldTermsAction();
    public static final String NAME = "indices:data/read/index_join/collect_field_terms";

    private CollectFieldTermsAction() {
        super(NAME, CollectFieldTermsResponse::new);
    }
}
