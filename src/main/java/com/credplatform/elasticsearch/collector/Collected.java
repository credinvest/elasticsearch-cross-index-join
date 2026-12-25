package com.credplatform.elasticsearch.collector;

import java.io.IOException;
import java.util.Collection;

import org.elasticsearch.common.io.stream.StreamInput;
import org.elasticsearch.common.io.stream.StreamOutput;
import org.roaringbitmap.FastAggregation;
import org.roaringbitmap.RoaringBitmap;

import it.unimi.dsi.fastutil.ints.IntIterator;
import it.unimi.dsi.fastutil.ints.IntOpenHashSet;

/**
 * A set of int join keys collected from an index.
 *
 * <p>Backed by a {@link RoaringBitmap} wherever the set travels or sits in heap.
 * A plain list or hash set costs 4 bytes or more per id, so 25M ids are ~100 MB per
 * primary shard. Roaring caps a dense set over a 100M id space at roughly 12 MB regardless of
 * cardinality, and sparse sets stay small as array containers, so both the wire and the heap
 * cost stop scaling with how broad the join filter is.
 *
 * <p>Implementations are free to accumulate in whatever structure suits them (see
 * {@link IndexCollector}, {@link SortingIndexCollector}); {@link #toBitmap()} is the one
 * canonical form every consumer can rely on.
 */
public interface Collected {

    boolean contains(int id);

    int size();

    IntIterator iterator();

    /**
     * The set as a Roaring bitmap. Implementations backed by a bitmap return it directly (no
     * copy); others materialise one. <b>Treat the result as read-only</b>: it may be the very
     * instance sitting in the node cache, read concurrently by other shards and served to other
     * nodes. Never call {@code runOptimize()} or any mutator on it.
     */
    default RoaringBitmap toBitmap() {
        RoaringBitmap bitmap = new RoaringBitmap();
        IntIterator it = iterator();
        while (it.hasNext()) {
            bitmap.add(it.nextInt());
        }
        bitmap.runOptimize();
        return bitmap;
    }

    default long sizeInBytes() {
        return toBitmap().getLongSizeInBytes();
    }

    /**
     * A 64-bit hash of the set's CONTENT, so two independently collected sets holding the same
     * ids compare equal. {@code BitmapTermsQuery} keys its {@code equals}/{@code
     * hashCode} on this, which is what lets the Lucene query cache recognise the same join on
     * a segment across requests — the alternative, comparing bitmaps, is a 10 MB compare per
     * cache probe per segment. Implementations should memoise it; the bitmap never changes.
     */
    default long contentHash() {
        return BitmapCollected.contentHash(toBitmap());
    }

    default void writeTo(StreamOutput out) throws IOException {
        BitmapCollected.writeBitmap(toBitmap(), out);
    }

    static Collected readFrom(StreamInput in) throws IOException {
        return new BitmapCollected(BitmapCollected.readBitmap(in));
    }

    static Collected empty() {
        return new BitmapCollected(new RoaringBitmap());
    }

    static Collected from(RoaringBitmap bitmap) {
        return new BitmapCollected(bitmap);
    }

    static Collected from(IntOpenHashSet set) {
        RoaringBitmap bitmap = new RoaringBitmap();
        IntIterator it = set.iterator();
        while (it.hasNext()) {
            bitmap.add(it.nextInt());
        }
        return new BitmapCollected(bitmap); // optimised once by the constructor
    }

    /** Union of two sets. Neither input is modified. */
    static Collected merge(Collected a, Collected b) {
        return new BitmapCollected(RoaringBitmap.or(a.toBitmap(), b.toBitmap()));
    }

    /** Union of many sets (one per shard, typically). Inputs are not modified. */
    static Collected union(Collection<? extends Collected> parts) {
        if (parts == null || parts.isEmpty()) {
            return empty();
        }
        if (parts.size() == 1) {
            return from(parts.iterator().next().toBitmap());
        }
        return new BitmapCollected(FastAggregation.or(parts.stream().map(Collected::toBitmap).iterator()));
    }
}
