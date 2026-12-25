package com.credplatform.elasticsearch.join;

import java.util.List;
import java.util.Map;
import java.util.function.Supplier;

import org.apache.lucene.search.FieldDoc;
import org.elasticsearch.index.query.QueryBuilder;
import org.elasticsearch.index.query.QueryBuilders;
import org.elasticsearch.index.shard.ShardId;
import org.elasticsearch.search.fetch.subphase.FetchSourceContext;
import org.elasticsearch.search.sort.SortBuilder;

import com.credplatform.elasticsearch.collector.IndexCollector;
import com.credplatform.elasticsearch.collector.SortedTerm;
import com.credplatform.elasticsearch.collector.SortingIndexCollector;

public class JoinSortIndexContext extends JoinIndexContext {

    private int sortMaxItems;

    public JoinSortIndexContext(String alias, String indexName, String primaryField, String joinField,
            FetchSourceContext fetchSource, QueryBuilder query, List<SortBuilder<?>> sorts, int sortMaxItems,
            int pageSize, int maxItems, Supplier<CollectIndexContext> parentContext, ShardId shardId,
            Map<String, Object> params) {
        super(alias, indexName, primaryField, joinField, fetchSource, query, sorts, pageSize, maxItems, parentContext,
                null, shardId, params);
        this.sortMaxItems = sortMaxItems;
    }

    /**
     * A sort context whose page was computed by the coordinator ({@code cluster_collect: true}). It never touches a local shard of the join index — which for an unaligned
     * join index may not even exist on this node.
     */
    public static JoinSortIndexContext prepopulated(String alias, String indexName, String primaryField,
            String joinField, FetchSourceContext fetchSource, List<SortedTerm> page, int sourceMaxItems,
            ShardId shardId, Map<String, Object> params) {
        JoinSortIndexContext ctx = new JoinSortIndexContext(alias, indexName, primaryField, joinField, fetchSource,
                QueryBuilders.matchAllQuery(), List.of(), page.size(), sourceMaxItems, page.size(), null, shardId,
                params);
        // -1: the page itself is bounded by sort_max_items; capping the doc map at the page SIZE
        // would drop hit metadata for entries beyond the first page when paging with an offset.
        ctx.setPrepopulatedCollector(new SortingIndexCollector(page, -1));
        return ctx;
    }

    @Override
    public int getCollectMaxItems() {
        return this.sortMaxItems;
    }

    @Override
    IndexCollector createCollector() {
        return new SortingIndexCollector(() -> getExpectedSize(), this.sortMaxItems, this.pageSize, getParams());
    }

    public int getOrder(int primaryId) {
        return ((SortingIndexCollector) this.getCollector()).getOrder(primaryId);
    }

    public FieldDoc getSortValues(int primaryId) {
        return ((SortingIndexCollector) this.getCollector()).getSortValues(primaryId);
    }
}
