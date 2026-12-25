package com.credplatform.elasticsearch.collector;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.function.Supplier;

import org.apache.lucene.search.FieldDoc;
import org.elasticsearch.search.lookup.Source;
import org.roaringbitmap.RoaringBitmap;

import it.unimi.dsi.fastutil.ints.IntIterator;
import it.unimi.dsi.fastutil.ints.IntIterators;

/**
 * Accumulates the join keys of one shard into a {@link RoaringBitmap}, plus (optionally) the
 * {@code _source} of collected documents keyed by join key.
 */
public class IndexCollector implements Collected {

    private final int sourceMaxItems;

    private RoaringBitmap bitmap;
    private boolean optimized;

    private final Map<Integer, List<CollectedDocInfo>> docMap;

    /**
     * @param expectedSize retained for API compatibility; a Roaring bitmap needs no pre-sizing
     *                     and asking a shard for its doc count is not free.
     */
    public IndexCollector(Supplier<Integer> expectedSize, int sourceMaxItems) {
        this.sourceMaxItems = sourceMaxItems;
        this.docMap = sourceMaxItems > 0 ? new HashMap<>(sourceMaxItems) : new HashMap<>();
    }

    public RoaringBitmap getTermsBitmap() {
        if (this.bitmap == null) {
            this.bitmap = new RoaringBitmap();
        }
        return bitmap;
    }

    public void add(int docId, int primaryId, int position, FieldDoc sortValues, Source source) {
        getTermsBitmap().add(primaryId);
        optimized = false;
    }

    public void addDocInfo(int docId, int primaryId, Source source) {
        // allow adding null source
        if (sourceMaxItems < 0 || docMap.size() < sourceMaxItems) {
            docMap.computeIfAbsent(primaryId, k -> new ArrayList<>()).add(new CollectedDocInfo(docId, source));
        }
    }

    public Map<Integer, List<CollectedDocInfo>> getDocMap() {
        return docMap;
    }

    @Override
    public IntIterator iterator() {
        return bitmap != null ? new BitmapCollected.RoaringIntIterator(bitmap.getIntIterator())
                : IntIterators.EMPTY_ITERATOR;
    }

    @Override
    public boolean contains(int primaryId) {
        return bitmap != null && bitmap.contains(primaryId);
    }

    @Override
    public int size() {
        return bitmap != null ? bitmap.getCardinality() : 0;
    }

    @Override
    public RoaringBitmap toBitmap() {
        RoaringBitmap b = getTermsBitmap();
        if (!optimized) {
            b.runOptimize();
            optimized = true;
        }
        return b;
    }

    @Override
    public long sizeInBytes() {
        return bitmap != null ? bitmap.getLongSizeInBytes() : 0L;
    }

    public String getCollectParams() {
        return "sourceMaxItems: " + Math.max(0, sourceMaxItems);
    }

    public String getCollectStats() {
        return "items: " + Math.max(0, size()) + ", bytes: " + sizeInBytes() + ", docMap: " + docMap.size();
    }

    public static class CollectedDocInfo {
        public final int docId;
        public final Source source;

        CollectedDocInfo(int docId, Source source) {
            this.docId = docId;
            this.source = source;
        }
    }
}
