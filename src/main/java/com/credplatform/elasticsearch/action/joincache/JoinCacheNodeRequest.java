package com.credplatform.elasticsearch.action.joincache;

import java.io.IOException;

import org.elasticsearch.common.io.stream.StreamInput;
import org.elasticsearch.common.io.stream.StreamOutput;
import org.elasticsearch.transport.TransportRequest;

public class JoinCacheNodeRequest extends TransportRequest {

    private final boolean invalidate;
    private final String index;
    private final String key;

    public JoinCacheNodeRequest(JoinCacheNodesRequest request) {
        this.invalidate = request.isInvalidate();
        this.index = request.getIndex();
        this.key = request.getKey();
    }

    public JoinCacheNodeRequest(StreamInput in) throws IOException {
        super(in);
        this.invalidate = in.readBoolean();
        this.index = in.readOptionalString();
        this.key = in.readOptionalString();
    }

    @Override
    public void writeTo(StreamOutput out) throws IOException {
        super.writeTo(out);
        out.writeBoolean(invalidate);
        out.writeOptionalString(index);
        out.writeOptionalString(key);
    }

    public boolean isInvalidate() {
        return invalidate;
    }

    public String getIndex() {
        return index;
    }

    public String getKey() {
        return key;
    }
}
