package com.credplatform.elasticsearch.action.collect;

import java.io.IOException;
import java.util.LinkedHashMap;
import java.util.Map;

import org.elasticsearch.action.support.broadcast.BroadcastShardRequest;
import org.elasticsearch.common.io.stream.StreamInput;
import org.elasticsearch.common.io.stream.StreamOutput;
import org.elasticsearch.index.shard.ShardId;

import com.credplatform.elasticsearch.collector.BitmapCollected;
import com.credplatform.elasticsearch.collector.Collected;

public class CollectFieldTermsShardRequest extends BroadcastShardRequest {

    private final Map<String, Object> collectParams;
    // Exactly one of the two is set. The coordinating node holds each preset serialised once,
    // and writes those bytes to every shard request; a data node reads them straight into
    // bitmaps (BitmapCollected.readBitmap), never into one array per preset, and
    // wraps each once, here. Both put the same bytes on the wire.
    private final Map<String, byte[]> presetTerms;
    private final Map<String, Collected> presetSets;

    public CollectFieldTermsShardRequest(ShardId shardId, CollectFieldTermsRequest request) {
        super(shardId, request);
        this.collectParams = request.getCollectParams();
        this.presetTerms = request.getPresetTerms();
        this.presetSets = null;
    }

    public CollectFieldTermsShardRequest(StreamInput in) throws IOException {
        super(in);
        this.collectParams = in.readMap();
        this.presetTerms = null;
        this.presetSets = in.readMap(StreamInput::readString, i -> Collected.from(BitmapCollected.readBitmap(i)));
    }

    @Override
    public void writeTo(StreamOutput out) throws IOException {
        super.writeTo(out);
        out.writeGenericMap(collectParams);
        if (presetTerms != null) {
            out.writeMap(presetTerms, StreamOutput::writeString, StreamOutput::writeByteArray);
        } else {
            out.writeMap(presetSets, StreamOutput::writeString, (o, set) -> BitmapCollected.writeBitmap(set.toBitmap(), o));
        }
    }

    public Map<String, Object> getCollectParams() {
        return collectParams;
    }

    /**
     * The preset sets by alias. Read off the wire, the request's own sets, built once; on the
     * coordinating node (a shard of its own), new ones from the shared bytes on every call.
     */
    public Map<String, Collected> getPresetSets() throws IOException {
        if (presetSets != null) {
            return presetSets;
        }
        Map<String, Collected> sets = new LinkedHashMap<>();
        for (Map.Entry<String, byte[]> e : presetTerms.entrySet()) {
            sets.put(e.getKey(), Collected.from(BitmapCollected.fromBytes(e.getValue())));
        }
        return sets;
    }

    public boolean isCollectSorted() {
        return Boolean.TRUE.equals(collectParams.get(CollectFieldTermsRequest.PARAM_COLLECT_SORTED));
    }
}
