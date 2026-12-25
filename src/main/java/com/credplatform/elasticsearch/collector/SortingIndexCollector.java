package com.credplatform.elasticsearch.collector;

import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.function.Supplier;

import org.apache.lucene.search.FieldDoc;
import org.elasticsearch.common.bytes.BytesReference;
import org.elasticsearch.search.fetch.subphase.FetchSourceContext;
import org.elasticsearch.search.lookup.Source;
import org.roaringbitmap.RoaringBitmap;

import it.unimi.dsi.fastutil.ints.IntIterator;
import it.unimi.dsi.fastutil.ints.IntIterators;

public class SortingIndexCollector extends IndexCollector {

    private final int sortMaxItems;
    private final Map<Integer, SortEntry> sortMap;

    private final boolean ignoreCollectSort;

    public SortingIndexCollector(Supplier<Integer> expectedSize, int sortMaxItems, int sourceMaxItems,
            Map<String, Object> params) {
        super(expectedSize, sourceMaxItems);
        this.sortMaxItems = sortMaxItems;

        this.ignoreCollectSort = params.get("ignore_collect_sort") instanceof Boolean
                && (Boolean) params.get("ignore_collect_sort");

        this.sortMap = !ignoreCollectSort && sortMaxItems > 0 ? new HashMap<>(sortMaxItems) : new HashMap<>();
    }

    /**
     * A collector whose sorted page was computed elsewhere — the coordinator, for
     * {@code cluster_collect: true} sorts — and shipped in. Nothing is collected
     * locally; the sort scripts read rank and sort values straight from the page.
     */
    public SortingIndexCollector(List<SortedTerm> page, int sourceMaxItems) {
        super(() -> 0, sourceMaxItems);
        this.sortMaxItems = page.size();
        this.ignoreCollectSort = false;
        this.sortMap = new HashMap<>(Math.max(16, page.size()));
        for (SortedTerm t : page) {
            Source source = t.source != null ? Source.fromBytes(t.source) : null;
            sortMap.putIfAbsent(t.id, new SortEntry(t.position, t.toFieldDoc(), source));
            // the fetch sub-phase reads joined hits off the doc map; fill it now, so the fetch
            // phase does no I/O of its own
            addDocInfo(-1, t.id, source);
        }
    }

    // override fully parent method to don't duplicate storing ids (can use the
    // idsOrder instead of the parent set)
    @Override
    public void add(int docId, int primaryId, int position, FieldDoc sortValues, Source source) {
        if (!ignoreCollectSort && (sortMaxItems < 0 || sortMap.size() < sortMaxItems)) {
            sortMap.computeIfAbsent(primaryId, k -> new SortEntry(position, sortValues, source));
        }
    }

    @Override
    public boolean contains(int primaryId) {
        return sortMap.containsKey(primaryId);
    }

    @Override
    public int size() {
        return sortMap.size();
    }

    @Override
    public IntIterator iterator() {
        if (sortMap.isEmpty()) {
            return IntIterators.EMPTY_ITERATOR;
        }
        return IntIterators.asIntIterator(sortMap.keySet().iterator());
    }

    @Override
    public RoaringBitmap toBitmap() {
        RoaringBitmap bitmap = new RoaringBitmap();
        for (Integer id : sortMap.keySet()) {
            bitmap.add(id);
        }
        bitmap.runOptimize();
        return bitmap;
    }

    public int getOrder(int primaryId) {
        SortEntry entry = sortMap.get(primaryId);
        return entry != null ? entry.position : -1;
    }

    public FieldDoc getSortValues(int primaryId) {
        SortEntry entry = sortMap.get(primaryId);
        return entry != null ? entry.sortValues : null;
    }

    /**
     * The collected page in rank order, as transportable entries. When the collect loaded
     * {@code _source}, each entry carries it filtered by {@code fetchSource} — filtered HERE so
     * the wire carries only the fields the caller asked for.
     */
    public List<SortedTerm> sortedEntries(FetchSourceContext fetchSource) {
        List<SortedTerm> out = new ArrayList<>(sortMap.size());
        for (Map.Entry<Integer, SortEntry> e : sortMap.entrySet()) {
            SortEntry entry = e.getValue();
            FieldDoc fd = entry.sortValues;
            BytesReference sourceBytes = null;
            if (entry.source != null) {
                Source filtered = fetchSource != null ? entry.source.filter(fetchSource.filter()) : entry.source;
                sourceBytes = filtered.internalSourceRef();
            }
            out.add(new SortedTerm(e.getKey(), entry.position, fd != null ? fd.fields : new Object[0], sourceBytes));
        }
        out.sort(Comparator.comparingInt((SortedTerm t) -> t.position).thenComparingInt(t -> t.id));
        return out;
    }

    public List<SortedTerm> sortedEntries() {
        return sortedEntries(null);
    }

    static final class SortEntry {
        final int position;
        final FieldDoc sortValues;
        final Source source;

        SortEntry(int position, FieldDoc sortValues, Source source) {
            this.position = position;
            this.sortValues = sortValues;
            this.source = source;
        }
    }

    @Override
    public String getCollectParams() {
        return super.getCollectParams() + ", sortMaxItems:" + sortMaxItems;
    }

    @Override
    public String getCollectStats() {
        return super.getCollectStats() + ", sortMap: " + sortMap.size();
    }

}
