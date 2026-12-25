package com.credplatform.elasticsearch.action.joincache;

import java.io.IOException;

import org.elasticsearch.action.support.nodes.BaseNodesRequest;
import org.elasticsearch.common.Strings;
import org.elasticsearch.common.io.stream.StreamInput;
import org.elasticsearch.common.io.stream.StreamOutput;

public class JoinCacheNodesRequest extends BaseNodesRequest<JoinCacheNodesRequest> {

    private final boolean invalidate;
    private final String index;
    private final String key;

    /**
     * @param invalidate drop matching entries instead of listing them
     * @param index      restrict to entries collected from this index name, alias or UUID (null = all)
     * @param key        restrict to this exact cache key (null = all)
     */
    public JoinCacheNodesRequest(boolean invalidate, String index, String key) {
        super(Strings.EMPTY_ARRAY);
        this.invalidate = invalidate;
        this.index = index;
        this.key = key;
    }

    public JoinCacheNodesRequest(StreamInput in) throws IOException {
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
