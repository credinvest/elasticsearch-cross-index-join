package com.credplatform.elasticsearch;

import java.io.IOException;
import java.util.List;
import java.util.Map;

import org.apache.lucene.util.BytesRef;
import org.elasticsearch.common.bytes.BytesArray;
import org.elasticsearch.common.bytes.BytesReference;
import org.elasticsearch.common.io.stream.BytesStreamOutput;
import org.elasticsearch.common.io.stream.StreamInput;
import org.elasticsearch.test.ESTestCase;
import org.roaringbitmap.RoaringBitmap;

import com.credplatform.elasticsearch.QueryInfoExtBuilder.SortPage;
import com.credplatform.elasticsearch.QueryInfoExtBuilder.TermsRef;
import com.credplatform.elasticsearch.collector.BitmapCollected;
import com.credplatform.elasticsearch.collector.SortedTerm;
import com.credplatform.elasticsearch.join.JoinCacheKey;

public class QueryInfoExtBuilderTests extends ESTestCase {

    public void testWireRoundTripCarriesTermsRefsSortPagesAndCounts() throws IOException {
        QueryInfoExtBuilder ext = new QueryInfoExtBuilder(new StubContext("uuid-1", 40));

        RoaringBitmap bitmap = new RoaringBitmap();
        bitmap.add(3);
        bitmap.add(99);
        JoinCacheKey key = JoinCacheKey.of("k1", "companies", List.of("uuid-a"), "id", "{\"match_all\":{}}");
        ext.putTerms("small", new TermsRef(key, "node-0", 2, new BytesArray(BitmapCollected.toBytes(bitmap))));
        ext.putTerms("big", new TermsRef(key, "node-0", 24_000_000, null));
        ext.putSortPage("s", new SortPage(List.of(
                new SortedTerm(7, 0, new Object[] { 100L, new BytesRef("acme") }),
                new SortedTerm(8, 1, new Object[] { 50L, null }, new BytesArray("{\"name\":\"acme\"}"))), true));
        ext.putPrimaryShardDocCounts(Map.of(0, 10L, 5, 7L));

        BytesStreamOutput out = new BytesStreamOutput();
        ext.writeTo(out);
        QueryInfoExtBuilder read = new QueryInfoExtBuilder(StreamInput.wrap(BytesReference.toBytes(out.bytes())));

        assertEquals("uuid-1", read.getUuid());
        assertEquals(40, read.getResultsOffset());

        TermsRef small = read.getTerms().get("small");
        assertEquals("k1", small.cacheKey);
        assertEquals("node-0", small.coordinatorNodeId);
        assertEquals(2, small.cardinality);
        assertNotNull(small.inline);
        assertTrue(BitmapCollected.fromBytes(small.inline).contains(99));
        assertEquals(List.of("uuid-a"), small.key().indexUuids);

        TermsRef big = read.getTerms().get("big");
        assertNull(big.inline);
        assertEquals(24_000_000, big.cardinality);

        SortPage page = read.getSortPages().get("s");
        assertTrue(page.full);
        assertEquals(2, page.entries.size());
        assertEquals(7, page.entries.get(0).id);
        assertEquals(100L, page.entries.get(0).sortValues[0]);
        assertEquals(new BytesRef("acme"), page.entries.get(0).sortValues[1]);
        assertNull(page.entries.get(1).sortValues[1]);
        assertNull(page.entries.get(0).source);
        assertEquals("{\"name\":\"acme\"}", page.entries.get(1).source.utf8ToString());

        assertEquals(Long.valueOf(7L), read.getPrimaryShardDocCounts().get(5));
    }

    /** Just enough of a QueryExecutionContext for the ext constructor. */
    private static final class StubContext extends QueryExecutionContext {
        private final String uuid;
        private final long offset;

        StubContext(String uuid, long offset) {
            super("primary", null, null);
            this.uuid = uuid;
            this.offset = offset;
        }

        @Override
        public String getUuid() {
            return uuid;
        }

        @Override
        public long getResultsOffset() {
            return offset;
        }
    }
}
