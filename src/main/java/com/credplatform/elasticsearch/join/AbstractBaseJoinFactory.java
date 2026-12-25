package com.credplatform.elasticsearch.join;

import java.util.Map;

import com.credplatform.elasticsearch.CrossIndexJoinPlugin;
import com.credplatform.elasticsearch.QueryExecutionContext;

public abstract class AbstractBaseJoinFactory {

    public static final String SCRIPT_LANG = "index_query";

    protected final CrossIndexJoinPlugin plugin;

    public AbstractBaseJoinFactory(CrossIndexJoinPlugin plugin) {
        this.plugin = plugin;
    }

    protected JoinIndexContext createJoinIndexContext(Map<String, Object> params) {
        return (JoinIndexContext) new CollectIndexContextFactory(params, false, getQueryExecutionContext()).createAndRegister();
    }

    protected JoinSortIndexContext createJoinSortIndexContext(Map<String, Object> params) {
        return (JoinSortIndexContext) new CollectIndexContextFactory(params, true, getQueryExecutionContext()).createAndRegister();
    }

    protected QueryExecutionContext getQueryExecutionContext() {
        QueryExecutionContext queryExecutionContext = QueryExecutionContext.get();

        if (queryExecutionContext == null) {
            throw new IllegalArgumentException("QueryExecutionContext is not set");
        }
        return queryExecutionContext;
    }
}
