package com.credplatform.elasticsearch.util;

import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.Map;
import java.util.PriorityQueue;

import org.apache.lucene.search.FieldDoc;
import org.apache.lucene.util.BytesRef;

import com.credplatform.elasticsearch.collector.SortedTerm;

/**
 * The plugin's order-preserving string encoding of Lucene sort values.
 *
 * <p>Expanded join sorts on the primary index compare these strings (see
 * {@code SearchInterceptor.expandJoinSortFields}), so ANY ordering the plugin computes for a
 * sorted join page — including the cross-shard merge a {@code cluster_collect} sort does at the
 * coordinator — must use the same encoding, or the merged page and the final hit order would
 * disagree on ties and near-ties.
 */
public final class SortValueEncoder {

    private SortValueEncoder() {
    }

    public static String encodeSortValue(FieldDoc doc, int sortPosition) {
        return encodeValue(doc.fields[sortPosition]);
    }

    public static String encodeValue(Object obj) {
        char prefix;
        if (obj instanceof Number) {
            prefix = obj instanceof Double || obj instanceof Float ? 'D' : 'L';
            obj = NumberAsStringEncoder.encodeToString((Number) obj);
        } else if (obj instanceof String) {
            prefix = 'S';
        } else if (obj instanceof Boolean) {
            prefix = 'B';
        } else if (obj instanceof BytesRef) {
            prefix = 'S';
            obj = ((BytesRef) obj).utf8ToString();
        } else {
            prefix = 'N'; // null
        }
        obj = obj != null ? obj.toString() : "";
        return prefix + ":" + obj;
    }

    /**
     * Per-position sort direction from a join script's {@code sort} parameter, in the two
     * shapes the plugin accepts: {@code {"field": "desc"}} and
     * {@code {"field": {"order": "desc", ...}}}. Anything else is ascending.
     */
    @SuppressWarnings("unchecked")
    public static boolean[] descending(List<Map<String, Object>> sorts) {
        if (sorts == null) {
            return new boolean[0];
        }
        boolean[] desc = new boolean[sorts.size()];
        for (int i = 0; i < sorts.size(); i++) {
            Map<String, Object> m = sorts.get(i);
            if (m == null || m.isEmpty()) {
                continue;
            }
            Object v = m.values().iterator().next();
            String order = null;
            if (v instanceof String) {
                order = (String) v;
            } else if (v instanceof Map) {
                Object o = ((Map<String, Object>) v).get("order");
                if (o instanceof String) {
                    order = (String) o;
                }
            }
            desc[i] = "desc".equalsIgnoreCase(order);
        }
        return desc;
    }

    /** Comparator over encoded sort values honouring per-position direction; ties broken by id. */
    public static Comparator<SortedTerm> comparator(boolean[] descending) {
        return (a, b) -> {
            int n = Math.min(a.sortValues.length, b.sortValues.length);
            for (int i = 0; i < n; i++) {
                int c = encodeValue(a.sortValues[i]).compareTo(encodeValue(b.sortValues[i]));
                if (c != 0) {
                    return i < descending.length && descending[i] ? -c : c;
                }
            }
            return Integer.compare(a.id, b.id);
        };
    }

    /**
     * k-way merge of per-shard sorted pages into one page of at most {@code limit} entries,
     * re-ranked 0..n-1. Each input list must already be in the plugin's order for the same
     * {@code descending} directions (which is how the shard produced it).
     */
    public static List<SortedTerm> merge(List<List<SortedTerm>> perShard, boolean[] descending, int limit) {
        Comparator<SortedTerm> cmp = comparator(descending);
        final class Head {
            final List<SortedTerm> list;
            int idx;

            Head(List<SortedTerm> list) {
                this.list = list;
            }

            SortedTerm current() {
                return list.get(idx);
            }
        }
        PriorityQueue<Head> heads = new PriorityQueue<>((x, y) -> cmp.compare(x.current(), y.current()));
        for (List<SortedTerm> l : perShard) {
            if (l != null && !l.isEmpty()) {
                heads.add(new Head(l));
            }
        }
        List<SortedTerm> out = new ArrayList<>(Math.min(limit, 1024));
        java.util.Set<Integer> seen = new java.util.HashSet<>();
        while (!heads.isEmpty() && out.size() < limit) {
            Head h = heads.poll();
            SortedTerm t = h.current();
            if (seen.add(t.id)) {
                out.add(t.withPosition(out.size()));
            }
            h.idx++;
            if (h.idx < h.list.size()) {
                heads.add(h);
            }
        }
        return out;
    }
}
