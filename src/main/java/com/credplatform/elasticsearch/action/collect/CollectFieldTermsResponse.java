package com.credplatform.elasticsearch.action.collect;

import java.io.IOException;
import java.util.Collections;
import java.util.List;
import java.util.Map;

import org.elasticsearch.ElasticsearchStatusException;
import org.elasticsearch.action.support.DefaultShardOperationFailedException;
import org.elasticsearch.action.support.broadcast.BroadcastResponse;
import org.elasticsearch.common.io.stream.StreamInput;
import org.elasticsearch.common.io.stream.StreamOutput;
import org.elasticsearch.rest.RestStatus;

import com.credplatform.elasticsearch.collector.Collected;
import com.credplatform.elasticsearch.collector.SortedTerm;

public class CollectFieldTermsResponse extends BroadcastResponse {

    private final String alias;
    private final String indexName;
    private final String fieldName;

    private final Collected collected;

    /** Documents matched per shard id — the shard's real total for the collect query. */
    private final Map<Integer, Long> shardDocCounts;

    /** Merged sorted page (empty unless the request asked for a sorted collect). */
    private final List<SortedTerm> sorted;

    public CollectFieldTermsResponse(StreamInput in) throws IOException {
        super(in);
        this.alias = in.readString();
        this.indexName = in.readString();
        this.fieldName = in.readString();
        this.collected = Collected.readFrom(in);
        this.shardDocCounts = in.readMap(StreamInput::readVInt, StreamInput::readVLong);
        this.sorted = in.readCollectionAsList(SortedTerm::new);
    }

    @Override
    public void writeTo(StreamOutput out) throws IOException {
        super.writeTo(out);
        out.writeString(alias);
        out.writeString(indexName);
        out.writeString(fieldName);
        collected.writeTo(out);
        out.writeMap(shardDocCounts, StreamOutput::writeVInt, StreamOutput::writeVLong);
        out.writeCollection(sorted);
    }

    /**
     * {@code null} when every primary of the collected index answered; otherwise why the set is
     * incomplete, as a 503. A join set missing a shard's keys answers WRONGLY, not partially (an
     * exclude lets those documents through), and the search's own {@code _shards} never shows
     * it, so callers fail rather than use or cache it.
     */
    public ElasticsearchStatusException incompleteReason(String what) {
        if (getFailedShards() == 0) {
            return null;
        }
        DefaultShardOperationFailedException[] failures = getShardFailures();
        String first = failures.length > 0 ? failures[0].reason() : "unknown";
        return new ElasticsearchStatusException("{} collected from {} of {} shards of [{}]; not using a partial set. "
                + "First failure: {}", RestStatus.SERVICE_UNAVAILABLE, what, getSuccessfulShards(), getTotalShards(),
                indexName, first);
    }

    public CollectFieldTermsResponse(int totalShards, int successfulShards, int failedShards,
            List<DefaultShardOperationFailedException> shardFailures, String alias, String indexName,
            String fieldName, Collected collected, Map<Integer, Long> shardDocCounts, List<SortedTerm> sorted) {
        super(totalShards, successfulShards, failedShards, shardFailures);
        this.alias = alias;
        this.indexName = indexName;
        this.fieldName = fieldName;
        this.collected = collected;
        this.shardDocCounts = shardDocCounts != null ? shardDocCounts : Collections.emptyMap();
        this.sorted = sorted != null ? sorted : Collections.emptyList();
    }

    public Collected getCollected() {
        return collected;
    }

    public Map<Integer, Long> getShardDocCounts() {
        return shardDocCounts;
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
        return "CollectFieldTermsResponse ["
                + "alias=" + alias + ", "
                + "indexName=" + indexName + ", "
                + "fieldName=" + fieldName + ", "
                + "terms=" + collected.size() + ", "
                + "bytes=" + collected.sizeInBytes() + ", "
                + "shards=" + shardDocCounts.size() + ", "
                + "sorted=" + sorted.size()
                + "]";
    }
}
