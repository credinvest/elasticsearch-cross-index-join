package com.credplatform.elasticsearch.action.collect;

import java.io.IOException;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.Map;

import org.elasticsearch.common.bytes.BytesReference;
import org.elasticsearch.common.io.stream.BytesStreamOutput;
import org.elasticsearch.common.io.stream.StreamInput;
import org.elasticsearch.index.shard.ShardId;
import org.elasticsearch.test.ESTestCase;
import org.roaringbitmap.RoaringBitmap;

import com.credplatform.elasticsearch.collector.BitmapCollected;
import com.credplatform.elasticsearch.collector.Collected;

public class CollectFieldTermsShardRequestTests extends ESTestCase {

    /**
     * A data node reads presets into bitmaps rather than byte arrays, and a node
     * on either side of a rolling upgrade must still read what the other wrote: the bytes the
     * coordinating node sends, read and written again by a data node, are the same bytes, and
     * every preset of several reads back whole (a bitmap that stopped short would shift the
     * next one).
     */
    public void testPresetsReadIntoBitmapsCrossTheWireUnchanged() throws IOException {
        RoaringBitmap runs = new RoaringBitmap();
        runs.add(0L, 3_000_000L);
        RoaringBitmap sparse = new RoaringBitmap();
        for (int i = 0; i < 20_000; i++) {
            sparse.add(randomIntBetween(0, 1_400_000_000));
        }
        // As the coordinating node builds them: from collected (optimised) sets.
        Map<String, byte[]> presets = new LinkedHashMap<>();
        presets.put("company", BitmapCollected.toBytes(Collected.from(runs).toBitmap()));
        presets.put("person", BitmapCollected.toBytes(Collected.from(sparse).toBitmap()));
        Map<String, Object> params = new HashMap<>();
        params.put("index_name", "people");
        CollectFieldTermsShardRequest sent = new CollectFieldTermsShardRequest(
                new ShardId("people", "_na_", 7), new CollectFieldTermsRequest(params, presets));

        BytesStreamOutput coordinator = new BytesStreamOutput();
        sent.writeTo(coordinator);
        byte[] wire = BytesReference.toBytes(coordinator.bytes());
        CollectFieldTermsShardRequest received = new CollectFieldTermsShardRequest(StreamInput.wrap(wire));

        assertEquals(7, received.shardId().id());
        assertEquals(runs, received.getPresetSets().get("company").toBitmap());
        assertEquals(sparse, received.getPresetSets().get("person").toBitmap());
        assertEquals(sent.getPresetSets().keySet(), received.getPresetSets().keySet());
        BytesStreamOutput dataNode = new BytesStreamOutput();
        received.writeTo(dataNode);
        assertArrayEquals(wire, BytesReference.toBytes(dataNode.bytes()));
    }
}
