package com.credplatform.elasticsearch.action.collect;

import java.io.IOException;
import java.util.Collections;
import java.util.List;
import java.util.Map;

import org.elasticsearch.action.support.broadcast.BroadcastRequest;
import org.elasticsearch.common.io.stream.StreamInput;
import org.elasticsearch.common.io.stream.StreamOutput;

import com.credplatform.elasticsearch.util.QueryUtil;

/**
 * Collect the values of {@code join_field} from every document of {@code index_name} matching
 * {@code query}, across all its primary shards.
 *
 * <p>Two extensions for {@code cluster_collect} sorts:
 * <ul>
 * <li>{@code presetTerms} — already-collected sets (alias → Roaring bytes) for join clauses
 * INSIDE {@code query}, so the coordinator can run the primary index's own query on the primary
 * index's shards (its {@code index_join} clauses resolve from these instead of collecting).</li>
 * <li>a {@code sort} + {@code collect_sorted: true} in the params — each shard returns its
 * top-{@code sort_max_items} in sort order with raw sort values; the coordinator merges.</li>
 * </ul>
 */
public class CollectFieldTermsRequest extends BroadcastRequest<CollectFieldTermsRequest> {

    public static final String PARAM_COLLECT_SORTED = "collect_sorted";
    public static final String PARAM_SORT_MAX_ITEMS = "sort_max_items";

    private final Map<String, Object> collectParams;
    private final Map<String, byte[]> presetTerms;

    public CollectFieldTermsRequest(Map<String, Object> collectParams) {
        this(collectParams, Collections.emptyMap());
    }

    public CollectFieldTermsRequest(Map<String, Object> collectParams, Map<String, byte[]> presetTerms) {
        super((String) collectParams.get("index_name"));
        this.collectParams = collectParams;
        this.presetTerms = presetTerms != null ? presetTerms : Collections.emptyMap();
    }

    public CollectFieldTermsRequest(StreamInput in) throws IOException {
        super(in);
        this.collectParams = in.readMap();
        this.presetTerms = in.readMap(StreamInput::readString, StreamInput::readByteArray);
    }

    @Override
    public void writeTo(StreamOutput out) throws IOException {
        super.writeTo(out);
        out.writeGenericMap(collectParams);
        out.writeMap(presetTerms, StreamOutput::writeString, StreamOutput::writeByteArray);
    }

    public Map<String, Object> getCollectParams() {
        return collectParams;
    }

    public Map<String, byte[]> getPresetTerms() {
        return presetTerms;
    }

    public String getAlias() {
        return QueryUtil.getScriptAlias(collectParams);
    }

    public String getIndexName() {
        return (String) collectParams.get("index_name");
    }

    public String getFieldName() {
        return (String) collectParams.get("join_field");
    }

    public boolean isCollectSorted() {
        return Boolean.TRUE.equals(collectParams.get(PARAM_COLLECT_SORTED));
    }

    public int getSortMaxItems() {
        Object v = collectParams.get(PARAM_SORT_MAX_ITEMS);
        return v instanceof Number ? ((Number) v).intValue() : -1;
    }

    @SuppressWarnings("unchecked")
    public List<Map<String, Object>> getSorts() {
        Object v = collectParams.get("sort");
        return v instanceof List ? (List<Map<String, Object>>) v : null;
    }
}
