package com.credplatform.elasticsearch.join;

import static com.credplatform.elasticsearch.join.CollectIndexContextFactory.MAX_ITEMS_LIMIT;

import java.util.Collections;
import java.util.concurrent.CompletableFuture;

import org.elasticsearch.index.query.QueryBuilders;

import com.credplatform.elasticsearch.QueryExecutionContext;
import com.credplatform.elasticsearch.util.QueryUtil;

public class PrimaryCollectIndexContext extends CollectIndexContext {

    public static final String ALIAS = "_primary_index";

    private QueryExecutionContext queryExecutionContext;

    public PrimaryCollectIndexContext(QueryExecutionContext queryExecutionContext, String primaryJoinField) {
        super(ALIAS, queryExecutionContext.getPrimaryIndexName(),
                primaryJoinField, null, QueryUtil.appendFilterToQueryBuilder(queryExecutionContext.getQuery(),
                        QueryUtil.filterOutNested(QueryBuilders.existsQuery(primaryJoinField))),
                MAX_ITEMS_LIMIT, queryExecutionContext.getShardId(), Collections.emptyMap());
        this.queryExecutionContext = queryExecutionContext;
    }

    @Override
    public CompletableFuture<CollectIndexContext> doCollect(boolean async) {
        return super.doCollect(async).whenComplete(
                (ctx, err) -> {
                    if (ctx != null && err == null) {
                        // matched DOCUMENTS, not distinct join keys: several primaries share a key
                        // (people at one company), so the key count would under-report total
                        // hits whenever a full sort page prunes the primary. Primaries
                        // with no key never match this collect's query (the `exists` filter
                        // above), so they are not counted: a full page prunes them from the hits
                        // too.
                        queryExecutionContext.setNumberOfResults(ctx.getMatchedDocs());
                    }
                });
    }
}
