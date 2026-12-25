package com.credplatform.elasticsearch.util;

import java.util.List;
import java.util.Map;

import org.apache.lucene.util.BytesRef;
import org.elasticsearch.test.ESTestCase;

import com.credplatform.elasticsearch.collector.SortedTerm;

public class SortValueEncoderTests extends ESTestCase {

    public void testEncodingPreservesNumericOrder() {
        long[] values = { Long.MIN_VALUE, -1_000L, -1L, 0L, 1L, 42L, 1_000_000_000_000L, Long.MAX_VALUE };
        for (int i = 1; i < values.length; i++) {
            String a = SortValueEncoder.encodeValue(values[i - 1]);
            String b = SortValueEncoder.encodeValue(values[i]);
            assertTrue(values[i - 1] + " should sort before " + values[i], a.compareTo(b) < 0);
        }
    }

    public void testDescendingParsing() {
        List<Map<String, Object>> sorts = List.of(
                Map.of("revenue", "desc"),
                Map.of("name.keyword", Map.of("order", "asc")),
                Map.of("employees", Map.of("order", "DESC", "missing", "_last")));
        boolean[] desc = SortValueEncoder.descending(sorts);
        assertArrayEquals(new boolean[] { true, false, true }, desc);
    }

    public void testMergeIsAKWayMergeHonouringDirection() {
        // shard pages already in (revenue desc, id asc) order
        List<SortedTerm> shard0 = List.of(
                new SortedTerm(1, 0, new Object[] { 900L }),
                new SortedTerm(2, 1, new Object[] { 500L }),
                new SortedTerm(3, 2, new Object[] { 100L }));
        List<SortedTerm> shard1 = List.of(
                new SortedTerm(4, 0, new Object[] { 700L }),
                new SortedTerm(5, 1, new Object[] { 500L }),
                new SortedTerm(6, 2, new Object[] { 50L }));
        List<SortedTerm> merged = SortValueEncoder.merge(List.of(shard0, shard1), new boolean[] { true }, 4);
        assertEquals(List.of(1, 4, 2, 5), merged.stream().map(t -> t.id).toList());
        // re-ranked 0..n-1
        for (int i = 0; i < merged.size(); i++) {
            assertEquals(i, merged.get(i).position);
        }
    }

    public void testMergeDeduplicatesIdsAndHandlesBytesRef() {
        List<SortedTerm> shard0 = List.of(new SortedTerm(1, 0, new Object[] { new BytesRef("acme") }));
        List<SortedTerm> shard1 = List.of(
                new SortedTerm(1, 0, new Object[] { new BytesRef("acme") }),
                new SortedTerm(2, 1, new Object[] { new BytesRef("zeta") }));
        List<SortedTerm> merged = SortValueEncoder.merge(List.of(shard0, shard1), new boolean[] { false }, 10);
        assertEquals(List.of(1, 2), merged.stream().map(t -> t.id).toList());
    }
}
