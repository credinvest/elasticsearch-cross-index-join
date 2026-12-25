package com.credplatform.elasticsearch.join;

import java.io.IOException;
import java.util.HashSet;
import java.util.Set;

import org.apache.lucene.document.Document;
import org.apache.lucene.document.IntPoint;
import org.apache.lucene.document.SortedNumericDocValuesField;
import org.apache.lucene.document.NumericDocValuesField;
import org.apache.lucene.index.DocValues;
import org.apache.lucene.index.NumericDocValues;
import org.apache.lucene.index.DirectoryReader;
import org.apache.lucene.index.IndexReader;
import org.apache.lucene.index.LeafReaderContext;
import org.apache.lucene.search.IndexSearcher;
import org.apache.lucene.search.TwoPhaseIterator;
import org.apache.lucene.search.Scorer;
import org.apache.lucene.search.DocIdSetIterator;
import org.apache.lucene.search.LRUQueryCache;
import org.apache.lucene.search.Query;
import org.apache.lucene.search.QueryCachingPolicy;
import org.apache.lucene.search.ScoreMode;
import org.apache.lucene.search.Weight;
import org.apache.lucene.store.Directory;
import org.apache.lucene.tests.index.RandomIndexWriter;
import org.elasticsearch.test.ESTestCase;
import org.roaringbitmap.RoaringBitmap;

import com.credplatform.elasticsearch.collector.Collected;

/**
 * The query-cache contract of {@link BitmapTermsQuery}: two instances built from
 * independently collected but equal sets are the SAME query, so Lucene's cache can serve page 2
 * from page 1's bitset; a different set is a different query; and the weight declares itself
 * cacheable on an ordinary doc-values segment.
 */
public class BitmapTermsQueryTests extends ESTestCase {

    private static Collected set(int... ids) {
        RoaringBitmap b = new RoaringBitmap();
        b.add(ids);
        return Collected.from(b);
    }

    public void testEqualityIsByContent() {
        BitmapTermsQuery a = new BitmapTermsQuery("jobs.companyId", set(1, 5, 9), true);
        BitmapTermsQuery b = new BitmapTermsQuery("jobs.companyId", set(9, 1, 5), true);
        assertEquals(a, b);
        assertEquals(a.hashCode(), b.hashCode());

        assertNotEquals(a, new BitmapTermsQuery("jobs.companyId", set(1, 5, 10), true));
        assertNotEquals(a, new BitmapTermsQuery("jobs.companyId", set(1, 5), true));
        assertNotEquals(a, new BitmapTermsQuery("jobs.companyId", set(1, 5, 9), false));
        assertNotEquals(a, new BitmapTermsQuery("companyId", set(1, 5, 9), true));
    }

    public void testCacheableAndServedFromTheQueryCache() throws IOException {
        try (Directory dir = newDirectory(); RandomIndexWriter w = new RandomIndexWriter(random(), dir)) {
            int docs = randomIntBetween(200, 2_000);
            for (int i = 0; i < docs; i++) {
                Document doc = new Document();
                int company = i % 37;
                doc.add(new IntPoint("companyId", company));
                doc.add(new SortedNumericDocValuesField("companyId", company));
                w.addDocument(doc);
            }
            try (IndexReader reader = w.getReader()) {
                IndexSearcher searcher = newSearcher(reader);
                // Every leaf is cacheable here: the default predicate skips segments under 10k docs.
                LRUQueryCache cache = new LRUQueryCache(100, 1 << 20, leaf -> true, Float.POSITIVE_INFINITY);
                searcher.setQueryCache(cache);
                searcher.setQueryCachingPolicy(new QueryCachingPolicy() {
                    @Override
                    public void onUse(Query query) {
                    }

                    @Override
                    public boolean shouldCache(Query query) {
                        return true;
                    }
                });

                Query q1 = new BitmapTermsQuery("companyId", set(3, 7, 11), true);
                Weight weight = searcher.createWeight(searcher.rewrite(q1), ScoreMode.COMPLETE_NO_SCORES, 1f);
                for (LeafReaderContext ctx : reader.leaves()) {
                    assertTrue(weight.isCacheable(ctx));
                }

                int expected = 0;
                for (int i = 0; i < docs; i++) {
                    int c = i % 37;
                    if (c == 3 || c == 7 || c == 11) {
                        expected++;
                    }
                }
                assertEquals(expected, searcher.count(q1));
                long missesAfterFirst = cache.getMissCount();
                assertTrue(missesAfterFirst > 0);

                // A NEW instance over an independently built equal set: a cache HIT, same answer.
                Query q2 = new BitmapTermsQuery("companyId", set(11, 3, 7), true);
                assertEquals(expected, searcher.count(q2));
                assertEquals(missesAfterFirst, cache.getMissCount());
                assertTrue(cache.getHitCount() > 0);

                // A different set must miss, never be served the old bitset.
                Query q3 = new BitmapTermsQuery("companyId", set(3, 7), true);
                assertTrue(searcher.count(q3) < expected);
                assertTrue(cache.getMissCount() > missesAfterFirst);

                // Exclude semantics are the complement (every doc here has a value).
                Query not = new BitmapTermsQuery("companyId", set(3, 7, 11), false);
                assertEquals(docs - expected, searcher.count(not));
            }
        }
    }

    public void testMultiValuedAnyMatchAndMissingValueSemantics() throws IOException {
        try (Directory dir = newDirectory(); RandomIndexWriter w = new RandomIndexWriter(random(), dir)) {
            Document two = new Document();
            two.add(new SortedNumericDocValuesField("companyId", 4));
            two.add(new SortedNumericDocValuesField("companyId", 8));
            w.addDocument(two);
            Document none = new Document(); // no companyId at all
            w.addDocument(none);
            Document other = new Document();
            other.add(new SortedNumericDocValuesField("companyId", 5));
            w.addDocument(other);
            try (IndexReader reader = w.getReader()) {
                IndexSearcher searcher = newSearcher(reader);
                assertEquals(1, searcher.count(new BitmapTermsQuery("companyId", set(8), true)));
                assertEquals(1, searcher.count(new BitmapTermsQuery("companyId", set(4), true)));
                assertEquals(0, searcher.count(new BitmapTermsQuery("companyId", set(6), true)));
                // exclude: the doc with no value always matches, the {4,8} doc never does
                assertEquals(2, searcher.count(new BitmapTermsQuery("companyId", set(8), false)));
                assertEquals(3, searcher.count(new BitmapTermsQuery("companyId", set(6), false)));
                Set<Integer> seen = new HashSet<>();
                seen.add(searcher.count(new BitmapTermsQuery("companyId", set(4, 5), true)));
                assertTrue(seen.contains(2));
            }
        }
    }

    /**
     * The include path must propose ONLY documents that carry a value: its
     * approximation is the doc-values iterator, so a segment where most documents lack the
     * field costs proportionally less, and its reported cost() says so. The exclude path must
     * still reach documents with no value, because those match.
     */
    public void testIncludeApproximationVisitsOnlyDocsWithValuesAndReportsThatCost() throws IOException {
        try (Directory dir = newDirectory(); RandomIndexWriter w = new RandomIndexWriter(random(), dir)) {
            int withValue = 0, total = randomIntBetween(500, 3_000);
            for (int i = 0; i < total; i++) {
                Document doc = new Document();
                // Doc ids need not equal insertion order under RandomIndexWriter, so carry an
                // explicit marker instead of inferring "has a value" from the id.
                doc.add(new NumericDocValuesField("hasValue", i % 4 == 0 ? 1 : 0));
                if (i % 4 == 0) { // one in four carries the field
                    doc.add(new SortedNumericDocValuesField("currentCompanyIds", i % 7));
                    withValue++;
                }
                w.addDocument(doc);
            }
            w.forceMerge(1);
            try (IndexReader reader = w.getReader()) {
                // A plain searcher with NO query cache: IndexSearcher.createWeight wraps
                // non-scoring weights in CachingWrapperWeight, which (once the policy decides to
                // cache) returns a bitset scorer with no two-phase view and reports the cached
                // cardinality as cost() — exactly the two things this test introspects.
                IndexSearcher searcher = new IndexSearcher(reader);
                searcher.setQueryCache(null);
                Query include = new BitmapTermsQuery("currentCompanyIds", set(0, 3), true);
                Weight wi = searcher.createWeight(searcher.rewrite(include), ScoreMode.COMPLETE_NO_SCORES, 1f);
                for (LeafReaderContext ctx : reader.leaves()) {
                    long cost = wi.scorerSupplier(ctx).cost();
                    assertTrue("include cost " + cost + " must be the docs-with-values count, not maxDoc " + ctx.reader().maxDoc(),
                            cost <= withValue && cost < ctx.reader().maxDoc());
                    // Walk the approximation: it must never land on a document without a value.
                    Scorer sc = wi.scorer(ctx);
                    TwoPhaseIterator tp = sc.twoPhaseIterator();
                    assertNotNull(tp);
                    DocIdSetIterator approx = tp.approximation();
                    NumericDocValues has = DocValues.getNumeric(ctx.reader(), "hasValue");
                    int visited = 0;
                    for (int d = approx.nextDoc(); d != DocIdSetIterator.NO_MORE_DOCS; d = approx.nextDoc()) {
                        assertTrue(has.advanceExact(d));
                        assertEquals("approximation proposed a doc with no value: " + d, 1L, has.longValue());
                        visited++;
                    }
                    assertEquals("approximation visited (total=" + total + ")", withValue, visited);
                }
                int expected = 0;
                for (int i = 0; i < total; i++) {
                    if (i % 4 == 0 && (i % 7 == 0 || i % 7 == 3)) {
                        expected++;
                    }
                }
                assertEquals("include count (total=" + total + " withValue=" + withValue + ")", expected, searcher.count(include));

                // Exclude: every doc WITHOUT a value matches, plus the with-value docs not in the set.
                Query exclude = new BitmapTermsQuery("currentCompanyIds", set(0, 3), false);
                assertEquals("exclude count (total=" + total + " withValue=" + withValue + " expectedInclude=" + expected + ")", total - expected, searcher.count(exclude));
                Weight we = searcher.createWeight(searcher.rewrite(exclude), ScoreMode.COMPLETE_NO_SCORES, 1f);
                for (LeafReaderContext ctx : reader.leaves()) {
                    assertEquals(ctx.reader().maxDoc(), we.scorerSupplier(ctx).cost());
                }
            }
        }
    }
}
