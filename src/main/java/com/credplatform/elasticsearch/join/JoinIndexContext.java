package com.credplatform.elasticsearch.join;

import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.function.Supplier;

import org.elasticsearch.index.query.QueryBuilder;
import org.elasticsearch.index.shard.ShardId;
import org.elasticsearch.search.fetch.subphase.FetchSourceContext;
import org.elasticsearch.search.sort.SortBuilder;

import com.credplatform.elasticsearch.collector.Collected;
import com.credplatform.elasticsearch.collector.IndexCollector;

public class JoinIndexContext extends CollectIndexContext {

    private String primaryField;

    private Supplier<CollectIndexContext> parentContext;

    private Collected collectedTerms;

    public JoinIndexContext(String alias, String indexName, String primaryField, String joinField,
            FetchSourceContext fetchSource,
            QueryBuilder query, List<SortBuilder<?>> sorts, int pageSize, int maxItems,
            Supplier<CollectIndexContext> parentContext, Collected collectedTerms, ShardId shardId,
            Map<String, Object> params) {
        super(alias, indexName, joinField != null ? joinField : DEFAULT_JOIN_FIELD, fetchSource, query, sorts,
                pageSize, maxItems, shardId, params);
        this.primaryField = primaryField != null ? primaryField : DEFAULT_PRIMARY_FIELD;
        this.parentContext = parentContext;
        this.collectedTerms = collectedTerms;

        if (collectedTerms != null) {
            collected.set(true);
        }
    }

    @Override
    IndexCollector createCollector() {
        return super.createCollector();
    }

    @Override
    protected CompletableFuture<CollectIndexContext> doCollect(boolean async) {
        if (collectedTerms != null) {
            return CompletableFuture.completedFuture(this);
        }

        if (parentContext != null) {
            return parentContext.get().doCollect(false);
        } else {
            return super.doCollect(async);
        }
    }

    /**
     * The effective join-key set this context filters with: the cluster-collected one, the
     * parent context's, or what this shard collected itself. Call after {@link #collect()}.
     */
    public Collected asCollected() {
        if (collectedTerms != null) {
            return collectedTerms;
        }
        if (parentContext != null) {
            return parentContext.get().getCollector();
        }
        return getCollector();
    }

    public String getPrimaryIndexField() {
        return this.primaryField;
    }

    public String getJoinIndexField() {
        return getFieldName();
    }

    @Override
    public boolean containsValue(Integer value) {
        if (value == null) {
            return false;
        }

        if (collectedTerms != null) {
            return collectedTerms.contains(value);
        }

        if (parentContext != null) {
            return parentContext.get().containsValue(value);
        }
        return super.containsValue(value);
    }

    @Override
    public String toString() {
        return getClass().getSimpleName() +
                " [alias=" + alias + ", indexName=" + indexName + ", field=" + fieldName + ", size=" + size()
                + ", parent=" + (parentContext != null ? parentContext.get() : null) + "]";
    }

}
