package com.credplatform.elasticsearch.action.joincache;

import java.io.IOException;
import java.util.List;

import org.elasticsearch.action.FailedNodeException;
import org.elasticsearch.action.support.nodes.BaseNodesResponse;
import org.elasticsearch.cluster.ClusterName;
import org.elasticsearch.common.io.stream.StreamInput;
import org.elasticsearch.common.io.stream.StreamOutput;
import org.elasticsearch.xcontent.ToXContentObject;
import org.elasticsearch.xcontent.XContentBuilder;

public class JoinCacheNodesResponse extends BaseNodesResponse<JoinCacheNodeResponse> implements ToXContentObject {

    public JoinCacheNodesResponse(StreamInput in) throws IOException {
        super(in);
    }

    public JoinCacheNodesResponse(ClusterName clusterName, List<JoinCacheNodeResponse> nodes,
            List<FailedNodeException> failures) {
        super(clusterName, nodes, failures);
    }

    @Override
    protected List<JoinCacheNodeResponse> readNodesFrom(StreamInput in) throws IOException {
        return in.readCollectionAsList(JoinCacheNodeResponse::new);
    }

    @Override
    protected void writeNodesTo(StreamOutput out, List<JoinCacheNodeResponse> nodes) throws IOException {
        out.writeCollection(nodes);
    }

    @Override
    public XContentBuilder toXContent(XContentBuilder builder, Params params) throws IOException {
        builder.startObject();
        int totalEntries = 0;
        int totalInvalidated = 0;
        builder.startObject("nodes");
        for (JoinCacheNodeResponse node : getNodes()) {
            builder.startObject(node.getNode().getId());
            builder.field("name", node.getNode().getName());
            builder.field("stats", node.getStats());
            builder.field("invalidated", node.getInvalidated());
            builder.field("entries", node.getEntries());
            builder.endObject();
            totalEntries += node.getEntries().size();
            totalInvalidated += node.getInvalidated();
        }
        builder.endObject();
        builder.field("total_entries", totalEntries);
        builder.field("total_invalidated", totalInvalidated);
        if (!failures().isEmpty()) {
            builder.startArray("failures");
            for (FailedNodeException f : failures()) {
                builder.startObject();
                builder.field("node_id", f.nodeId());
                builder.field("reason", f.getMessage());
                builder.endObject();
            }
            builder.endArray();
        }
        builder.endObject();
        return builder;
    }
}
