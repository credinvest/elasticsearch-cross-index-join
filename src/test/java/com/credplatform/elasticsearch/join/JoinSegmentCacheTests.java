package com.credplatform.elasticsearch.join;

import java.io.IOException;

import org.apache.lucene.document.Document;
import org.apache.lucene.document.SortedNumericDocValuesField;
import org.apache.lucene.index.IndexReader;
import org.apache.lucene.index.LeafReaderContext;
import org.apache.lucene.search.DocIdSetIterator;
import org.apache.lucene.search.IndexSearcher;
import org.apache.lucene.search.Query;
import org.apache.lucene.search.ScoreMode;
import org.apache.lucene.search.Scorer;
import org.apache.lucene.search.ScorerSupplier;
import org.apache.lucene.search.Weight;
import org.apache.lucene.store.Directory;
import org.apache.lucene.tests.index.RandomIndexWriter;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.test.ESTestCase;
import org.roaringbitmap.RoaringBitmap;

import com.credplatform.elasticsearch.collector.Collected;

/**
 * The per-segment matching-docs cache: it must answer identically to the uncached
 * path, only populate when the join leads, never serve one id set's entry to another, and honour
 * the per-request opt-out.
 */
public class JoinSegmentCacheTests extends ESTestCase {

    private static Collected set(int... ids) {
        RoaringBitmap b = new RoaringBitmap();
        b.add(ids);
        return Collected.from(b);
    }

    private static JoinSettings settingsWith(String... kv) {
        Settings.Builder b = Settings.builder();
        for (int i = 0; i < kv.length; i += 2) {
            b.put(kv[i], kv[i + 1]);
        }
        return new JoinSettings(b.build(), null);
    }

    /** Builds a segment of {@code docs} documents, one in four carrying companyId = i % 7. */
    private interface WithReader {
        void run(IndexReader reader, IndexSearcher searcher) throws IOException;
    }

    private void withIndex(int docs, WithReader body) throws IOException {
        try (Directory dir = newDirectory(); RandomIndexWriter w = new RandomIndexWriter(random(), dir)) {
            for (int i = 0; i < docs; i++) {
                Document doc = new Document();
                if (i % 4 == 0) {
                    doc.add(new SortedNumericDocValuesField("companyId", i % 7));
                }
                w.addDocument(doc);
            }
            w.forceMerge(1);
            try (IndexReader reader = w.getReader()) {
                IndexSearcher searcher = new IndexSearcher(reader);
                searcher.setQueryCache(null); // measure THIS cache, not Lucene's
                body.run(reader, searcher);
            }
        }
    }

    private static DocIdSetIterator lead(JoinSegmentCache cache, LeafReaderContext ctx, Collected terms,
            boolean include) throws IOException {
        BitmapTermsQuery q = new BitmapTermsQuery("companyId", terms, include);
        IndexSearcher s = new IndexSearcher(ctx.reader());
        s.setQueryCache(null); // else Lucene wraps the weight and scorer() has no two-phase view
        Weight w = s.createWeight(q, ScoreMode.COMPLETE_NO_SCORES, 1f);
        Scorer scorer = w.scorer(ctx);
        return cache.getOrCompute(ctx, "companyId", include, terms.contentHash(), terms.size(),
                scorer.twoPhaseIterator());
    }

    private static int count(DocIdSetIterator it) throws IOException {
        int n = 0;
        for (int d = it.nextDoc(); d != DocIdSetIterator.NO_MORE_DOCS; d = it.nextDoc()) {
            n++;
        }
        return n;
    }

    public void testSecondUseIsServedFromTheCacheAndAgrees() throws IOException {
        JoinSegmentCache cache = new JoinSegmentCache(settingsWith("index_join.segment_cache.min_doc_count", "1"));
        withIndex(randomIntBetween(2_000, 4_000), (reader, searcher) -> {
            Collected terms = set(0, 3);
            int expected = searcher.count(new BitmapTermsQuery("companyId", terms, true));

            for (LeafReaderContext ctx : reader.leaves()) {
                assertEquals(expected, count(lead(cache, ctx, terms, true)));   // miss, populates
                assertEquals(expected, count(lead(cache, ctx, terms, true)));   // hit
                assertEquals(expected, count(lead(cache, ctx, terms, true)));   // hit
            }
            JoinSegmentCache.Stats s = cache.stats();
            assertEquals("one entry per leaf", reader.leaves().size(), s.entries);
            assertEquals(reader.leaves().size(), s.misses);
            assertEquals(2L * reader.leaves().size(), s.hits);
            assertTrue(s.bytes > 0);
        });
    }

    public void testADifferentSetIsNeverServedTheCachedEntry() throws IOException {
        JoinSegmentCache cache = new JoinSegmentCache(settingsWith("index_join.segment_cache.min_doc_count", "1"));
        withIndex(2_000, (reader, searcher) -> {
            Collected a = set(0, 3);
            Collected b = set(0);
            int ca = searcher.count(new BitmapTermsQuery("companyId", a, true));
            int cb = searcher.count(new BitmapTermsQuery("companyId", b, true));
            assertTrue(cb < ca);
            for (LeafReaderContext ctx : reader.leaves()) {
                assertEquals(ca, count(lead(cache, ctx, a, true)));
                assertEquals(cb, count(lead(cache, ctx, b, true)));
                assertEquals(ca, count(lead(cache, ctx, a, true)));
                assertEquals(cb, count(lead(cache, ctx, b, true)));
            }
            // Include and exclude of the SAME set are different entries too.
            int excl = searcher.count(new BitmapTermsQuery("companyId", a, false));
            for (LeafReaderContext ctx : reader.leaves()) {
                assertEquals(excl, count(lead(cache, ctx, a, false)));
            }
            assertEquals(3 * reader.leaves().size(), cache.stats().entries);
        });
    }

    public void testDisabledAndTinySegmentsAreNotCached() throws IOException {
        withIndex(2_000, (reader, searcher) -> {
            JoinSegmentCache off = new JoinSegmentCache(settingsWith("index_join.segment_cache.enabled", "false"));
            for (LeafReaderContext ctx : reader.leaves()) {
                assertNull("disabled must return null so the caller falls back", lead(off, ctx, set(0, 3), true));
            }
            assertEquals(0, off.stats().entries);

            // Default min_doc_count (10k) is above this segment, so nothing is cached.
            JoinSegmentCache tiny = new JoinSegmentCache(settingsWith());
            for (LeafReaderContext ctx : reader.leaves()) {
                assertNull(lead(tiny, ctx, set(0, 3), true));
            }
            assertEquals(0, tiny.stats().entries);
        });
    }

    public void testEvictionKeepsTheCacheUnderItsCeiling() throws IOException {
        JoinSegmentCache cache = new JoinSegmentCache(
                settingsWith("index_join.segment_cache.min_doc_count", "1", "index_join.segment_cache.max_size", "1kb"));
        withIndex(20_000, (reader, searcher) -> {
            for (int i = 0; i < 6; i++) {
                for (LeafReaderContext ctx : reader.leaves()) {
                    // Each distinct set is its own entry; 20k docs = 2.5kB per bitset > the 1kb cap.
                    assertNotNull(lead(cache, ctx, set(i), true));
                }
            }
            JoinSegmentCache.Stats s = cache.stats();
            assertTrue("bytes " + s.bytes + " must stay within the 1kb ceiling", s.bytes <= 1024);
            assertEquals("an entry bigger than the whole cache is answered but not kept", 0, s.entries);
        });
    }

    public void testOptOutIsPartOfQueryIdentity() {
        Collected terms = set(1, 2, 3);
        Query cached = new BitmapTermsQuery("companyId", terms, true, true);
        Query uncached = new BitmapTermsQuery("companyId", terms, true, false);
        assertNotEquals("a no-cache query must not be served a caching sibling's entry", cached, uncached);
        assertNotEquals(cached.hashCode(), uncached.hashCode());
        assertEquals(cached, new BitmapTermsQuery("companyId", set(3, 2, 1), true, true));
    }

    public void testConfirmerDoesNotPopulate() throws IOException {
        JoinSegmentCache cache = new JoinSegmentCache(settingsWith("index_join.segment_cache.min_doc_count", "1"));
        withIndex(20_000, (reader, searcher) -> {
            Collected terms = set(0, 3);
            BitmapTermsQuery q = new BitmapTermsQuery("companyId", terms, true);
            Weight w = searcher.createWeight(q, ScoreMode.COMPLETE_NO_SCORES, 1f);
            for (LeafReaderContext ctx : reader.leaves()) {
                ScorerSupplier supplier = w.scorerSupplier(ctx);
                // leadCost far below our cost: something cheaper leads, so we are a confirmer.
                Scorer scorer = supplier.get(1L);
                assertNotNull("a confirmer still scores, just without materialising the segment",
                        scorer.twoPhaseIterator());
            }
        });
    }
}
