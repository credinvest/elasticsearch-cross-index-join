package com.credplatform.elasticsearch.collector;

import java.io.DataInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.nio.ByteBuffer;

import org.elasticsearch.common.bytes.BytesReference;
import org.elasticsearch.common.io.stream.StreamInput;
import org.elasticsearch.common.io.stream.StreamOutput;
import org.roaringbitmap.RoaringBitmap;

import it.unimi.dsi.fastutil.ints.IntIterator;

/**
 * {@link Collected} backed directly by a {@link RoaringBitmap}.
 *
 * <p><b>Read-only after construction.</b> A cached set is read by every concurrent shard on a
 * node and served to every pulling node, all through this one instance. {@code runOptimize()}
 * rewrites containers in place and is documented as unsafe alongside any other operation on
 * the same bitmap, so it runs exactly once, here, while the constructing thread is the only
 * holder; nothing afterwards mutates the bitmap — {@link #writeBitmap} and {@link #toBytes} are
 * plain reads.
 */
public final class BitmapCollected implements Collected {

    /**
     * Below this cardinality the Roaring probe is already cheap (few containers, mostly array
     * containers), and a dense probe would cost more heap than the set itself.
     */
    static final int DENSE_MIN_CARDINALITY = 1 << 20; // 1,048,576
    /** Upper bound on the id space a dense probe may span: 2^28 bits = 32 MB. */
    static final int DENSE_MAX_ID = (1 << 28) - 1;

    private final RoaringBitmap bitmap;
    private final int cardinality;
    private final int last;
    private final boolean denseEligible;
    private volatile long[] dense;
    private volatile long contentHash;
    private volatile boolean hashed;

    public BitmapCollected(RoaringBitmap bitmap) {
        bitmap.runOptimize();
        this.bitmap = bitmap;
        this.cardinality = bitmap.getCardinality();
        this.last = cardinality == 0 ? -1 : bitmap.last();
        this.denseEligible = cardinality >= DENSE_MIN_CARDINALITY && last >= 0 && last <= DENSE_MAX_ID;
    }

    /**
     * Membership probe. This runs once per candidate document in the {@code index_join} confirm
     * loop, so millions of times per shard on a broad join. Against the Roaring bitmap each call
     * is a binary search over the high-key containers, then a container lookup, cache-missing
     * all the way. For the large sets that dominate that loop,
     * a plain bitset over the id space is one array load instead, and costs the same heap as
     * the Roaring form does for dense sets (ids spanning 100M values are ~12 MB either way).
     * Built lazily on first probe, so partial bitmaps that only travel (collect responses on
     * the coordinator) never pay for it; {@link #sizeInBytes()} accounts for it up front.
     */
    @Override
    public boolean contains(int id) {
        if (denseEligible) {
            if (id < 0 || id > last) {
                return false;
            }
            long[] d = dense;
            if (d == null) {
                d = buildDense();
            }
            return (d[id >>> 6] & (1L << id)) != 0;
        }
        return bitmap.contains(id);
    }

    private synchronized long[] buildDense() {
        long[] d = dense;
        if (d == null) {
            final long[] bits = new long[(last >>> 6) + 1];
            bitmap.forEach((int id) -> bits[id >>> 6] |= 1L << id);
            dense = d = bits;
        }
        return d;
    }

    /** Whether {@link #contains} probes a dense bitset for this set (visible for tests). */
    boolean usesDenseProbe() {
        return denseEligible;
    }

    @Override
    public long contentHash() {
        if (!hashed) {
            contentHash = contentHash(bitmap);
            hashed = true;
        }
        return contentHash;
    }

    /**
     * Content hash of a bitmap: Roaring's own content {@code hashCode()} (which walks every
     * container) widened with the cardinality and the largest id, so two sets that collide on
     * the 32-bit hash still have to agree on size and range.
     */
    public static long contentHash(RoaringBitmap bitmap) {
        int card = bitmap.getCardinality();
        long lastId = card == 0 ? -1 : bitmap.last();
        return ((long) bitmap.hashCode() << 32) ^ (card * 0x9E3779B97F4A7C15L) ^ Long.rotateLeft(lastId, 17);
    }

    @Override
    public int size() {
        return cardinality;
    }

    @Override
    public IntIterator iterator() {
        return new RoaringIntIterator(bitmap.getIntIterator());
    }

    @Override
    public RoaringBitmap toBitmap() {
        return bitmap;
    }

    /** Heap footprint, including the dense probe this set WILL build if it is eligible. */
    @Override
    public long sizeInBytes() {
        long bytes = bitmap.getLongSizeInBytes();
        if (denseEligible) {
            bytes += ((long) (last >>> 6) + 1) * Long.BYTES;
        }
        return bytes;
    }

    @Override
    public void writeTo(StreamOutput out) throws IOException {
        writeBitmap(bitmap, out);
    }

    /**
     * Length-prefixed portable Roaring serialisation. A pure read of {@code bitmap} — never
     * optimises or otherwise mutates it, because the instance may be shared (see class doc).
     * Serialised to a byte[] first: the bitmap's own {@code serialize(DataOutput)} writes byte
     * by byte, and one write per byte through a {@link StreamOutput} is a poor fit for 10 MB.
     */
    public static void writeBitmap(RoaringBitmap bitmap, StreamOutput out) throws IOException {
        byte[] bytes = toBytes(bitmap);
        out.writeVInt(bytes.length);
        out.writeBytes(bytes);
    }

    /**
     * Reads what {@link #writeBitmap} wrote straight into Roaring's containers (at most 8 KB
     * each), never into one byte[] of the whole set. A set can reach 100 MB or more, one copy per
     * shard request: as a single array each is a G1 humongous allocation needing dozens of
     * contiguous regions, which can run a data node out of heap.
     */
    public static RoaringBitmap readBitmap(StreamInput in) throws IOException {
        int len = in.readVInt();
        return deserialize(in, len);
    }

    /** The {@code len} bytes at {@code in} as a bitmap, leaving {@code in} just past them. */
    private static RoaringBitmap deserialize(StreamInput in, long len) throws IOException {
        LengthBoundInput bounded = new LengthBoundInput(in, len);
        RoaringBitmap bitmap = new RoaringBitmap();
        // With a buffer Roaring reads each container in bulk, not a call per byte.
        bitmap.deserialize(new DataInputStream(bounded), new byte[READ_BUFFER_BYTES]);
        bounded.skipRest();
        return bitmap;
    }

    /** Roaring's bulk-read buffer: one bitmap container. */
    private static final int READ_BUFFER_BYTES = 8192;

    /**
     * The {@code len} bytes of one bitmap, so a short one cannot read past it. Reads through
     * {@link StreamInput#readBytes}, which every stream implements in bulk; InputStream's own
     * read(byte[], int, int) may fall back to a call per byte.
     */
    private static final class LengthBoundInput extends InputStream {
        private final StreamInput in;
        private long remaining;

        LengthBoundInput(StreamInput in, long len) {
            this.in = in;
            this.remaining = len;
        }

        @Override
        public int read() throws IOException {
            if (remaining <= 0) {
                return -1;
            }
            remaining--;
            return in.readByte() & 0xFF;
        }

        @Override
        public int read(byte[] b, int off, int len) throws IOException {
            if (remaining <= 0) {
                return -1;
            }
            int n = (int) Math.min(len, remaining);
            in.readBytes(b, off, n);
            remaining -= n;
            return n;
        }

        /** Leaves the stream at the field after the bitmap, whatever Roaring did not read. */
        void skipRest() throws IOException {
            in.skipNBytes(remaining);
            remaining = 0;
        }
    }

    /** Pure read; callers that built {@code bitmap} themselves optimise it before sharing. */
    public static byte[] toBytes(RoaringBitmap bitmap) {
        ByteBuffer buffer = ByteBuffer.allocate(bitmap.serializedSizeInBytes());
        bitmap.serialize(buffer);
        return buffer.array();
    }

    public static RoaringBitmap fromBytes(byte[] bytes) throws IOException {
        RoaringBitmap bitmap = new RoaringBitmap();
        bitmap.deserialize(ByteBuffer.wrap(bytes));
        return bitmap;
    }

    /** As {@link #readBitmap}: a (paged) reference is read in place, not copied into one array. */
    public static RoaringBitmap fromBytes(BytesReference bytes) throws IOException {
        return deserialize(bytes.streamInput(), bytes.length());
    }

    /** Adapts Roaring's own iterator to the fastutil one the rest of the plugin speaks. */
    static final class RoaringIntIterator implements IntIterator {
        private final org.roaringbitmap.IntIterator delegate;

        RoaringIntIterator(org.roaringbitmap.IntIterator delegate) {
            this.delegate = delegate;
        }

        @Override
        public boolean hasNext() {
            return delegate.hasNext();
        }

        @Override
        public int nextInt() {
            return delegate.next();
        }
    }
}
