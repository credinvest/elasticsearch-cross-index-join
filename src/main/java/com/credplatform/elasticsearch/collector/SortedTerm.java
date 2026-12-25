package com.credplatform.elasticsearch.collector;

import java.io.IOException;

import org.apache.lucene.search.FieldDoc;
import org.elasticsearch.common.bytes.BytesReference;
import org.elasticsearch.common.io.stream.StreamInput;
import org.elasticsearch.common.io.stream.StreamOutput;
import org.elasticsearch.common.io.stream.Writeable;
import org.elasticsearch.common.lucene.Lucene;

/**
 * One entry of a sorted join collect: the join key, its rank, and the raw Lucene sort values
 * that produced the rank. Sort values are the comparator's own objects (Long, Double,
 * BytesRef, ...), written with {@link Lucene#writeSortValue} so they survive the wire in the
 * same shape the local (shard-aligned) sort path sees them in a {@link FieldDoc}.
 */
public final class SortedTerm implements Writeable {

    public final int id;
    public final int position;
    public final Object[] sortValues;
    /**
     * The joined document's {@code _source} (already filtered by the sort's {@code _source}
     * parameter), or {@code null}. Travels with the page so the fetch phase never has to go
     * and get it — a blocking fetch from a search thread is a deadlock waiting for a small
     * search pool.
     */
    public final BytesReference source;

    public SortedTerm(int id, int position, Object[] sortValues) {
        this(id, position, sortValues, null);
    }

    public SortedTerm(int id, int position, Object[] sortValues, BytesReference source) {
        this.id = id;
        this.position = position;
        this.sortValues = sortValues != null ? sortValues : new Object[0];
        this.source = source;
    }

    public SortedTerm(StreamInput in) throws IOException {
        this.id = in.readInt();
        this.position = in.readVInt();
        int n = in.readVInt();
        this.sortValues = new Object[n];
        for (int i = 0; i < n; i++) {
            this.sortValues[i] = Lucene.readSortValue(in);
        }
        this.source = in.readOptionalBytesReference();
    }

    @Override
    public void writeTo(StreamOutput out) throws IOException {
        out.writeInt(id);
        out.writeVInt(position);
        out.writeVInt(sortValues.length);
        for (Object v : sortValues) {
            Lucene.writeSortValue(out, v);
        }
        out.writeOptionalBytesReference(source);
    }

    public SortedTerm withPosition(int newPosition) {
        return new SortedTerm(id, newPosition, sortValues, source);
    }

    public FieldDoc toFieldDoc() {
        return new FieldDoc(-1, Float.NaN, sortValues);
    }

    @Override
    public String toString() {
        return "SortedTerm[id=" + id + ", position=" + position + ", values=" + java.util.Arrays.toString(sortValues)
                + (source != null ? ", source=" + source.length() + "B" : "") + "]";
    }
}
