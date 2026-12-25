package com.credplatform.elasticsearch;

import java.io.IOException;
import java.util.Collections;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;

import org.elasticsearch.common.bytes.BytesReference;
import org.elasticsearch.common.io.stream.StreamInput;
import org.elasticsearch.common.io.stream.StreamOutput;
import org.elasticsearch.common.io.stream.Writeable;
import org.elasticsearch.search.SearchExtBuilder;
import org.elasticsearch.xcontent.XContentBuilder;

import com.credplatform.elasticsearch.collector.SortedTerm;
import com.credplatform.elasticsearch.join.JoinCacheKey;

/**
 * The coordinator's side-channel to every shard of a join-aware search (travels in
 * {@code source.ext}).
 *
 * <p>Carries, per join alias:
 * <ul>
 * <li>{@link TermsRef} — how to obtain the cluster-collected join-key set: inline Roaring bytes
 * for small sets, otherwise a cache key the shard's node resolves from its own cache or pulls
 * once from the coordinator. Before this the whole set travelled inline, once per
 * shard, as a varint list.</li>
 * <li>{@link SortPage} — the merged sorted page of a {@code cluster_collect} join sort, so the
 * shard's sort scripts read rank and sort values without collecting anything locally.</li>
 * </ul>
 * plus the primary index's per-shard matched-document counts, used to restore total hits after
 * the primary is pruned to the sorted page.
 */
public class QueryInfoExtBuilder extends SearchExtBuilder {

    public static final String NAME = "query_info";

    private static final byte VERSION = 2;

    private final String uuid;
    private final long resultsOffset;

    private final Map<String, TermsRef> terms = new LinkedHashMap<>();
    private final Map<String, SortPage> sortPages = new LinkedHashMap<>();
    private final Map<Integer, Long> primaryShardDocCounts = new HashMap<>();

    public static final class TermsRef implements Writeable {
        public final String cacheKey;
        public final String indexName;
        public final List<String> indexUuids;
        public final String joinField;
        public final String queryJson;
        public final String coordinatorNodeId;
        public final long cardinality;
        /** Roaring bytes, or {@code null} when the set travels by key. */
        public final BytesReference inline;

        public TermsRef(JoinCacheKey key, String coordinatorNodeId, long cardinality, BytesReference inline) {
            this.cacheKey = key.key;
            this.indexName = key.indexName;
            this.indexUuids = key.indexUuids;
            this.joinField = key.joinField;
            this.queryJson = key.queryJson;
            this.coordinatorNodeId = coordinatorNodeId;
            this.cardinality = cardinality;
            this.inline = inline;
        }

        public TermsRef(StreamInput in) throws IOException {
            this.cacheKey = in.readString();
            this.indexName = in.readString();
            this.indexUuids = in.readStringCollectionAsList();
            this.joinField = in.readString();
            this.queryJson = in.readString();
            this.coordinatorNodeId = in.readOptionalString();
            this.cardinality = in.readVLong();
            this.inline = in.readOptionalBytesReference();
        }

        @Override
        public void writeTo(StreamOutput out) throws IOException {
            out.writeString(cacheKey);
            out.writeString(indexName);
            out.writeStringCollection(indexUuids);
            out.writeString(joinField);
            out.writeString(queryJson);
            out.writeOptionalString(coordinatorNodeId);
            out.writeVLong(cardinality);
            out.writeOptionalBytesReference(inline);
        }

        public JoinCacheKey key() {
            return JoinCacheKey.of(cacheKey, indexName, indexUuids, joinField, queryJson);
        }

        @Override
        public String toString() {
            return "TermsRef[key=" + cacheKey.substring(0, Math.min(12, cacheKey.length())) + "… index=" + indexName
                    + " field=" + joinField + " n=" + cardinality + (inline != null ? " inline=" + inline.length()
                            + "B" : " by-key from " + coordinatorNodeId) + "]";
        }
    }

    public static final class SortPage implements Writeable {
        public final List<SortedTerm> entries;
        /** The page reached {@code sort_max_items}, so the primary was pruned to it. */
        public final boolean full;

        public SortPage(List<SortedTerm> entries, boolean full) {
            this.entries = entries;
            this.full = full;
        }

        public SortPage(StreamInput in) throws IOException {
            this.entries = in.readCollectionAsList(SortedTerm::new);
            this.full = in.readBoolean();
        }

        @Override
        public void writeTo(StreamOutput out) throws IOException {
            out.writeCollection(entries);
            out.writeBoolean(full);
        }
    }

    public QueryInfoExtBuilder(QueryExecutionContext queryExecutionContext) {
        this.uuid = queryExecutionContext.getUuid();
        this.resultsOffset = queryExecutionContext.getResultsOffset();
    }

    public QueryInfoExtBuilder(StreamInput in) throws IOException {
        this.uuid = in.readString();
        this.resultsOffset = in.readLong();
        byte version = in.readByte();
        if (version != VERSION) {
            throw new IllegalStateException("query_info ext version " + version + " is not supported by this plugin build ("
                    + VERSION + "); the cluster is mid-upgrade");
        }
        int n = in.readVInt();
        for (int i = 0; i < n; i++) {
            terms.put(in.readString(), new TermsRef(in));
        }
        n = in.readVInt();
        for (int i = 0; i < n; i++) {
            sortPages.put(in.readString(), new SortPage(in));
        }
        primaryShardDocCounts.putAll(in.readMap(StreamInput::readVInt, StreamInput::readVLong));
    }

    @Override
    public void writeTo(StreamOutput out) throws IOException {
        out.writeString(uuid);
        out.writeLong(resultsOffset);
        out.writeByte(VERSION);
        out.writeVInt(terms.size());
        for (Map.Entry<String, TermsRef> e : terms.entrySet()) {
            out.writeString(e.getKey());
            e.getValue().writeTo(out);
        }
        out.writeVInt(sortPages.size());
        for (Map.Entry<String, SortPage> e : sortPages.entrySet()) {
            out.writeString(e.getKey());
            e.getValue().writeTo(out);
        }
        out.writeMap(primaryShardDocCounts, StreamOutput::writeVInt, StreamOutput::writeVLong);
    }

    @Override
    public XContentBuilder toXContent(XContentBuilder builder, Params params) throws IOException {
        return builder;
    }

    @Override
    public String getWriteableName() {
        return NAME;
    }

    public String getUuid() {
        return uuid;
    }

    public long getResultsOffset() {
        return resultsOffset;
    }

    public Map<String, TermsRef> getTerms() {
        return Collections.unmodifiableMap(terms);
    }

    public void putTerms(String alias, TermsRef ref) {
        synchronized (terms) {
            terms.put(alias, ref);
        }
    }

    public Map<String, SortPage> getSortPages() {
        return Collections.unmodifiableMap(sortPages);
    }

    public void putSortPage(String alias, SortPage page) {
        synchronized (sortPages) {
            sortPages.put(alias, page);
        }
    }

    public Map<Integer, Long> getPrimaryShardDocCounts() {
        return Collections.unmodifiableMap(primaryShardDocCounts);
    }

    public void putPrimaryShardDocCounts(Map<Integer, Long> counts) {
        synchronized (primaryShardDocCounts) {
            primaryShardDocCounts.putAll(counts);
        }
    }

    @Override
    public boolean equals(Object obj) {
        if (this == obj)
            return true;
        if (obj == null || getClass() != obj.getClass())
            return false;
        QueryInfoExtBuilder other = (QueryInfoExtBuilder) obj;
        return Objects.equals(this.uuid, other.uuid);
    }

    @Override
    public int hashCode() {
        return Objects.hash(uuid);
    }

    @Override
    public String toString() {
        return "QueryInfoExtBuilder [UUID=" + uuid + ", terms=" + terms.keySet() + ", sortPages=" + sortPages.keySet()
                + ", shardCounts=" + primaryShardDocCounts.size() + "]";
    }
}
