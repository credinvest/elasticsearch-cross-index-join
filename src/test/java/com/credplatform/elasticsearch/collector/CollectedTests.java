package com.credplatform.elasticsearch.collector;

import java.io.IOException;

import org.apache.lucene.util.BytesRefIterator;
import org.elasticsearch.common.bytes.BytesReference;
import org.elasticsearch.common.io.stream.BytesStreamOutput;
import org.elasticsearch.common.io.stream.StreamInput;
import org.elasticsearch.test.ESTestCase;
import org.roaringbitmap.RoaringBitmap;

import it.unimi.dsi.fastutil.ints.IntIterator;
import it.unimi.dsi.fastutil.ints.IntOpenHashSet;

public class CollectedTests extends ESTestCase {

    public void testRoundTripThroughStream() throws IOException {
        RoaringBitmap bitmap = new RoaringBitmap();
        int n = randomIntBetween(1, 50_000);
        for (int i = 0; i < n; i++) {
            bitmap.add(randomIntBetween(0, 90_000_000));
        }
        Collected original = Collected.from(bitmap);

        BytesStreamOutput out = new BytesStreamOutput();
        original.writeTo(out);
        Collected read = Collected.readFrom(StreamInput.wrap(BytesReference.toBytes(out.bytes())));

        assertEquals(original.size(), read.size());
        IntIterator it = original.iterator();
        while (it.hasNext()) {
            assertTrue(read.contains(it.nextInt()));
        }
        assertEquals(original.toBitmap(), read.toBitmap());

        // Inline index_join terms arrive as a paged BytesReference (16 KB pages) and are read in place.
        RoaringBitmap paged = new RoaringBitmap();
        for (int id = 0; id < 1_000_000; id += 3) {
            paged.add(id); // ~16 bitmap containers, ~128 KB serialised
        }
        BytesStreamOutput raw = new BytesStreamOutput();
        raw.writeBytes(BitmapCollected.toBytes(paged));
        BytesReference ref = raw.bytes();
        BytesRefIterator pages = ref.iterator();
        int pageCount = 0;
        while (pages.next() != null) {
            pageCount++;
        }
        assertTrue("the reference must span pages, had " + pageCount, pageCount > 1);
        assertEquals(paged, BitmapCollected.fromBytes(ref));
    }

    public void testReadingABitmapAllocatesNoArrayOfTheWholeSet() throws IOException {
        // A very large preset must not be read into one byte[] first. Read straight into containers, the set costs its
        // own size once; through a whole-set array it costs twice that.
        RoaringBitmap bitmap = new RoaringBitmap();
        for (int id = 0; id < 64_000_000; id += 2) {
            bitmap.add(id); // every other id: ~1,000 8 KB bitmap containers, ~8 MB serialised
        }
        BytesStreamOutput out = new BytesStreamOutput();
        BitmapCollected.writeBitmap(bitmap, out);
        out.writeInt(0x5EED);
        byte[] wire = BytesReference.toBytes(out.bytes());
        StreamInput in = StreamInput.wrap(wire);

        com.sun.management.ThreadMXBean threads = (com.sun.management.ThreadMXBean) java.lang.management.ManagementFactory
                .getThreadMXBean();
        long before = threads.getCurrentThreadAllocatedBytes();
        RoaringBitmap read = BitmapCollected.readBitmap(in);
        long allocated = threads.getCurrentThreadAllocatedBytes() - before;

        assertEquals(bitmap, read);
        assertEquals("the field after the bitmap", 0x5EED, in.readInt());
        assertTrue("read allocated " + allocated + " B for a " + wire.length + " B bitmap", allocated < wire.length * 1.5);
    }

    public void testDenseSetStaysSmallOnTheWire() throws IOException {
        // A dense set must not scale with cardinality the way a list of 4-byte ids does.
        RoaringBitmap bitmap = new RoaringBitmap();
        bitmap.add(0L, 20_000_000L); // 20M consecutive ids -> run containers
        Collected dense = Collected.from(bitmap);
        BytesStreamOutput out = new BytesStreamOutput();
        dense.writeTo(out);
        long varintBytes = 20_000_000L * 4;
        assertTrue("dense set should be far below varint size, was " + out.size(), out.size() < varintBytes / 100);
    }

    public void testSerialisationNeverMutatesASharedBitmap() {
        RoaringBitmap raw = new RoaringBitmap();
        raw.add(0L, 100_000L); // run-friendly, so runOptimize() would change the representation
        raw.add(5_000_000);
        Collected shared = Collected.from(raw); // optimised once, here
        assertTrue("constructor must have optimised", raw.hasRunCompression());
        long sizeAfterConstruction = raw.getLongSizeInBytes();
        byte[] first = BitmapCollected.toBytes(shared.toBitmap());
        byte[] second = BitmapCollected.toBytes(shared.toBitmap());
        assertArrayEquals(first, second);
        assertEquals("serialising must not touch the shared instance", sizeAfterConstruction, raw.getLongSizeInBytes());
        assertSame("toBitmap() hands out the shared instance, not a copy", raw, shared.toBitmap());
    }

    public void testFromIntOpenHashSetAndUnion() {
        IntOpenHashSet a = new IntOpenHashSet();
        a.add(1);
        a.add(5);
        IntOpenHashSet b = new IntOpenHashSet();
        b.add(5);
        b.add(9);
        Collected union = Collected.merge(Collected.from(a), Collected.from(b));
        assertEquals(3, union.size());
        assertTrue(union.contains(1));
        assertTrue(union.contains(5));
        assertTrue(union.contains(9));
        assertFalse(union.contains(2));

        Collected many = Collected.union(java.util.List.of(Collected.from(a), Collected.from(b), Collected.empty()));
        assertEquals(union.toBitmap(), many.toBitmap());
    }

    public void testIndexCollectorAccumulates() {
        IndexCollector collector = new IndexCollector(() -> 0, 0);
        collector.add(0, 42, 0, null, null);
        collector.add(1, 7, 1, null, null);
        collector.add(2, 42, 2, null, null);
        assertEquals(2, collector.size());
        assertTrue(collector.contains(42));
        assertTrue(collector.contains(7));
        assertFalse(collector.contains(8));
        assertEquals(2, collector.toBitmap().getCardinality());
    }

    public void testSortingCollectorPrepopulatedKeepsRankAndValues() {
        java.util.List<SortedTerm> page = java.util.List.of(
                new SortedTerm(30, 0, new Object[] { 100L }),
                new SortedTerm(10, 1, new Object[] { 200L }),
                new SortedTerm(20, 2, new Object[] { 300L }));
        SortingIndexCollector collector = new SortingIndexCollector(page, 0);
        assertEquals(3, collector.size());
        assertEquals(0, collector.getOrder(30));
        assertEquals(1, collector.getOrder(10));
        assertEquals(-1, collector.getOrder(99));
        assertEquals(200L, collector.getSortValues(10).fields[0]);
        assertEquals(page.stream().map(t -> t.id).toList(),
                collector.sortedEntries().stream().map(t -> t.id).toList());
    }

    public void testContentHashIsContentNotIdentity() {
        RoaringBitmap a = new RoaringBitmap();
        RoaringBitmap b = new RoaringBitmap();
        int n = randomIntBetween(1, 20_000);
        for (int i = 0; i < n; i++) {
            int id = randomIntBetween(0, 90_000_000);
            a.add(id);
            b.add(id);
        }
        Collected ca = Collected.from(a);
        Collected cb = Collected.from(b);
        assertNotSame(ca, cb);
        assertEquals(ca.contentHash(), cb.contentHash());
        assertEquals(ca.contentHash(), ca.contentHash()); // memoised, stable

        RoaringBitmap c = b.clone();
        c.add(90_000_001);
        assertNotEquals(ca.contentHash(), Collected.from(c).contentHash());
        // Same cardinality, one id swapped: must still differ.
        RoaringBitmap d = b.clone();
        int victim = d.first();
        d.remove(victim);
        d.add(90_000_002);
        assertEquals(cb.size(), Collected.from(d).size());
        assertNotEquals(cb.contentHash(), Collected.from(d).contentHash());
    }

    public void testDenseProbeMatchesRoaringForLargeSets() {
        RoaringBitmap bitmap = new RoaringBitmap();
        bitmap.add(1_000L, 1_000L + BitmapCollected.DENSE_MIN_CARDINALITY); // a run, eligible on its own
        for (int i = 0; i < 5_000; i++) {
            bitmap.add(randomIntBetween(0, 80_000_000));
        }
        BitmapCollected dense = new BitmapCollected(bitmap.clone());
        assertTrue(dense.usesDenseProbe());
        assertEquals(bitmap.getCardinality(), dense.size());

        for (int i = 0; i < 100_000; i++) {
            int id = randomIntBetween(0, 100_000_000);
            assertEquals("id " + id, bitmap.contains(id), dense.contains(id));
        }
        assertFalse(dense.contains(-1));
        assertFalse(dense.contains(Integer.MAX_VALUE));
        assertFalse(dense.contains(bitmap.last() + 1));
        assertTrue(dense.contains(bitmap.last()));
        assertTrue(dense.contains(bitmap.first()));
        // Heap accounting includes the probe it will build.
        assertTrue(dense.sizeInBytes() >= bitmap.getLongSizeInBytes() + (bitmap.last() / 64L) * Long.BYTES);
    }

    public void testSmallOrHugeIdSpaceSetsKeepTheRoaringProbe() {
        RoaringBitmap small = new RoaringBitmap();
        for (int i = 0; i < 1_000; i++) {
            small.add(randomIntBetween(0, 90_000_000));
        }
        BitmapCollected s = new BitmapCollected(small.clone());
        assertFalse(s.usesDenseProbe());
        assertEquals(small.getLongSizeInBytes(), s.sizeInBytes());
        for (int i = 0; i < 10_000; i++) {
            int id = randomIntBetween(0, 100_000_000);
            assertEquals(small.contains(id), s.contains(id));
        }

        RoaringBitmap wide = new RoaringBitmap();
        wide.add(0L, (long) BitmapCollected.DENSE_MIN_CARDINALITY + 10);
        wide.add(BitmapCollected.DENSE_MAX_ID + 1); // one id past the dense cap -> not eligible
        BitmapCollected w = new BitmapCollected(wide);
        assertFalse(w.usesDenseProbe());
        assertTrue(w.contains(BitmapCollected.DENSE_MAX_ID + 1));
        assertTrue(w.contains(5));
        assertFalse(w.contains(BitmapCollected.DENSE_MIN_CARDINALITY + 10));

        assertFalse(new BitmapCollected(new RoaringBitmap()).usesDenseProbe());
        assertFalse(Collected.empty().contains(0));
    }
}
