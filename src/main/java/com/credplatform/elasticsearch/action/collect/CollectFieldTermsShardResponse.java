package com.credplatform.elasticsearch.action.collect;

import java.io.IOException;
import java.util.Collections;
import java.util.List;

import org.elasticsearch.action.support.broadcast.BroadcastShardResponse;
import org.elasticsearch.common.io.stream.StreamInput;
import org.elasticsearch.common.io.stream.StreamOutput;
import org.elasticsearch.index.shard.ShardId;
import org.roaringbitmap.RoaringBitmap;

import com.credplatform.elasticsearch.collector.BitmapCollected;
import com.credplatform.elasticsearch.collector.SortedTerm;

public class CollectFieldTermsShardResponse extends BroadcastShardResponse {

    private final String alias;
    private final String indexName;
    private final String fieldName;
    private final RoaringBitmap terms;
    private final long docCount;
    private final List<SortedTerm> sorted;

    public CollectFieldTermsShardResponse(ShardId shardId, String alias, String indexName, String fieldName,
            RoaringBitmap terms, long docCount, List<SortedTerm> sorted) {
        super(shardId);
        this.alias = alias;
        this.indexName = indexName;
        this.fieldName = fieldName;
        this.terms = terms;
        this.docCount = docCount;
        this.sorted = sorted != null ? sorted : Collections.emptyList();
    }

    public CollectFieldTermsShardResponse(StreamInput in) throws IOException {
        super(in);
        this.alias = in.readString();
        this.indexName = in.readString();
        this.fieldName = in.readString();
        this.terms = BitmapCollected.readBitmap(in);
        this.docCount = in.readVLong();
        this.sorted = in.readCollectionAsList(SortedTerm::new);
    }

    @Override
    public void writeTo(StreamOutput out) throws IOException {
        super.writeTo(out);
        out.writeString(alias);
        out.writeString(indexName);
        out.writeString(fieldName);
        BitmapCollected.writeBitmap(terms, out);
        out.writeVLong(docCount);
        out.writeCollection(sorted);
    }

    public RoaringBitmap getTerms() {
        return terms;
    }

    public long getDocCount() {
        return docCount;
    }

    public List<SortedTerm> getSorted() {
        return sorted;
    }

    public String getAlias() {
        return alias;
    }

    public String getIndexName() {
        return indexName;
    }

    public String getFieldName() {
        return fieldName;
    }

    @Override
    public String toString() {
        return "CollectFieldTermsShardResponse ["
                + "shardId=" + getShardId() + ", "
                + "alias=" + alias + ", "
                + "indexName=" + indexName + ", "
                + "fieldName=" + fieldName + ", "
                + "terms=" + terms.getCardinality() + ", "
                + "docCount=" + docCount + ", "
                + "sorted=" + sorted.size()
                + "]";
    }
}
