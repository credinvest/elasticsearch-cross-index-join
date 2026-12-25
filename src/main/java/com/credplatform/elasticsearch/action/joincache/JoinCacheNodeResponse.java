package com.credplatform.elasticsearch.action.joincache;

import java.io.IOException;
import java.util.List;
import java.util.Map;

import org.elasticsearch.action.support.nodes.BaseNodeResponse;
import org.elasticsearch.cluster.node.DiscoveryNode;
import org.elasticsearch.common.io.stream.StreamInput;
import org.elasticsearch.common.io.stream.StreamOutput;

public class JoinCacheNodeResponse extends BaseNodeResponse {

    private final List<Map<String, Object>> entries;
    private final Map<String, Object> stats;
    private final int invalidated;

    public JoinCacheNodeResponse(DiscoveryNode node, List<Map<String, Object>> entries, Map<String, Object> stats,
            int invalidated) {
        super(node);
        this.entries = entries;
        this.stats = stats;
        this.invalidated = invalidated;
    }

    public JoinCacheNodeResponse(StreamInput in) throws IOException {
        super(in);
        this.entries = in.readCollectionAsList(i -> i.readMap());
        this.stats = in.readMap();
        this.invalidated = in.readVInt();
    }

    @Override
    public void writeTo(StreamOutput out) throws IOException {
        super.writeTo(out);
        out.writeCollection(entries, (o, m) -> o.writeGenericMap(m));
        out.writeGenericMap(stats);
        out.writeVInt(invalidated);
    }

    public List<Map<String, Object>> getEntries() {
        return entries;
    }

    public Map<String, Object> getStats() {
        return stats;
    }

    public int getInvalidated() {
        return invalidated;
    }
}
