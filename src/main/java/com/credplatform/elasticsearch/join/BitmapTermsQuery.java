package com.credplatform.elasticsearch.join;

import java.io.IOException;
import java.util.Objects;

import org.apache.lucene.document.IntPoint;
import org.apache.lucene.document.LongPoint;
import org.apache.lucene.index.DocValues;
import org.apache.lucene.index.LeafReaderContext;
import org.apache.lucene.index.SortedNumericDocValues;
import org.apache.lucene.search.ConstantScoreScorer;
import org.apache.lucene.search.ConstantScoreWeight;
import org.apache.lucene.search.DocIdSetIterator;
import org.apache.lucene.search.IndexOrDocValuesQuery;
import org.apache.lucene.search.IndexSearcher;
import org.apache.lucene.search.MatchNoDocsQuery;
import org.apache.lucene.search.Query;
import org.apache.lucene.search.QueryVisitor;
import org.apache.lucene.search.ScoreMode;
import org.apache.lucene.search.Scorer;
import org.apache.lucene.search.ScorerSupplier;
import org.apache.lucene.search.TwoPhaseIterator;
import org.apache.lucene.search.Weight;
import org.elasticsearch.index.mapper.MappedFieldType;
import org.elasticsearch.index.query.SearchExecutionContext;
import org.roaringbitmap.RoaringBitmap;

import com.credplatform.elasticsearch.collector.Collected;

/**
 * Lucene query matching documents whose numeric {@code field} holds a value in a collected
 * join-key set. This is what the native {@code index_join} query compiles to.
 *
 * <p>Two shapes, chosen by {@link #build}:
 * <ul>
 * <li><b>doc-values confirmation</b> — a {@link TwoPhaseIterator} over all docs that checks the
 * field's doc values against the bitmap. Cheap per doc (one bitmap lookup), no index seek, so
 * it can only ever CONFIRM candidates produced by other clauses. This is what the
 * {@code join_filter} script does, minus the script overhead and with any-value semantics for
 * multi-valued fields.</li>
 * <li><b>index-or-doc-values</b> — the confirmation above wrapped with a points-index set query
 * ({@link LongPoint#newSetQuery} / {@link IntPoint#newSetQuery}) in an
 * {@link IndexOrDocValuesQuery}, exactly how Elasticsearch executes a numeric {@code terms}
 * query. Lucene then picks per segment: lead with the points index when the join set is
 * selective, confirm via doc values when another clause leads. This restores the index
 * acceleration the script path never had. Built only for {@code include} semantics, indexed
 * fields, and sets at or below {@code index_join.points_lead_max_terms} (default 10,000).
 * <p>That bound is small ON PURPOSE and is measured, not guessed: building the points query sorts
 * the id array and constructs a BKD merge-join per shard, and that cost lands BEFORE
 * {@link IndexOrDocValuesQuery} can choose the cheaper side. Past ~10k ids it stops paying for
 * itself; by ~1M it costs 7.4x the doc-values-only path. See {@code JoinSettings}.</li>
 * </ul>
 *
 * <p>Semantics mirror the script's: with {@code include}, a doc with no value never matches;
 * with {@code exclude}, a doc with no value always matches.
 *
 * <p><b>Query-cacheable.</b> {@link #equals}/{@link #hashCode} are keyed on the field, the
 * direction and the set's {@link Collected#contentHash() content hash}, not on the instance, so
 * the same join arriving in a later request (page 2 of the same filter, a dashboard refresh)
 * is the same query to Lucene's {@code LRUQueryCache}, and after the usage-tracking policy has
 * seen it enough times (5, for a query of this shape) the per-segment result is a cached bitset
 * intersection instead of a fresh confirm over every candidate. A changed set changes
 * the hash, so a stale entry is simply never hit again and ages out.
 */
public final class BitmapTermsQuery extends Query {

    private final String field;
    private final Collected terms;
    private final boolean include;
    /**
     * Whether this join may populate {@link JoinSegmentCache}. Part of equals/hashCode ON
     * PURPOSE, although it cannot change the result: a caller that asked not to cache must not
     * then be served from an entry a caching sibling put there, which is what equality would
     * otherwise allow through Lucene's own query cache.
     */
    private final boolean segmentCacheable;

    public BitmapTermsQuery(String field, Collected terms, boolean include) {
        this(field, terms, include, true);
    }

    public BitmapTermsQuery(String field, Collected terms, boolean include, boolean segmentCacheable) {
        this.field = Objects.requireNonNull(field);
        this.terms = Objects.requireNonNull(terms);
        this.include = include;
        this.segmentCacheable = segmentCacheable;
    }

    /**
     * The query for {@code field ∈ terms} (or {@code ∉}, when {@code include} is false), using
     * the index-or-doc-values shape when the mapping and cardinality allow it.
     */
    public static Query build(SearchExecutionContext context, String field, Collected terms, boolean include,
            int pointsLeadMaxTerms) {
        return build(context, field, terms, include, pointsLeadMaxTerms, true);
    }

    public static Query build(SearchExecutionContext context, String field, Collected terms, boolean include,
            int pointsLeadMaxTerms, boolean segmentCacheable) {
        if (include && terms.size() == 0) {
            return new MatchNoDocsQuery("index_join: empty join set for field [" + field + "]");
        }
        Query docValues = new BitmapTermsQuery(field, terms, include, segmentCacheable);
        if (!include || pointsLeadMaxTerms <= 0 || terms.size() > pointsLeadMaxTerms) {
            return docValues;
        }
        MappedFieldType fieldType = context.getFieldType(field);
        if (fieldType == null || !fieldType.isIndexed()) {
            return docValues;
        }
        RoaringBitmap bitmap = terms.toBitmap();
        switch (fieldType.typeName()) {
            case "long": {
                int[] ints = bitmap.toArray(); // sorted ascending (unsigned; ids are non-negative)
                long[] longs = new long[ints.length];
                for (int i = 0; i < ints.length; i++) {
                    longs[i] = ints[i];
                }
                return new IndexOrDocValuesQuery(LongPoint.newSetQuery(field, longs), docValues);
            }
            case "integer":
            case "short":
            case "byte":
                return new IndexOrDocValuesQuery(IntPoint.newSetQuery(field, bitmap.toArray()), docValues);
            default:
                return docValues;
        }
    }

    /** The node's segment cache, or null when components are absent (unit tests, tooling). */
    private static JoinSegmentCache segmentCache() {
        try {
            return com.credplatform.elasticsearch.CrossIndexJoinPluginComponents.getInstance()
                    .joinSegmentCache;
        } catch (IllegalStateException e) {
            return null;
        }
    }

    @Override
    public Weight createWeight(IndexSearcher searcher, ScoreMode scoreMode, float boost) throws IOException {
        return new ConstantScoreWeight(this, boost) {

            @Override
            public ScorerSupplier scorerSupplier(LeafReaderContext context) throws IOException {
                final int maxDoc = context.reader().maxDoc();
                final Weight weight = this;
                // Include: the candidate set is "docs that HAVE a value", and the doc-values
                // iterator knows that count. Reporting it (instead of maxDoc) lets a conjunction
                // lead with this clause when it is the cheapest one, and gives
                // IndexOrDocValuesQuery a truthful estimate to weigh the points side against.
                final long cost = include ? DocValues.getSortedNumeric(context.reader(), field).cost() : maxDoc;
                return new ScorerSupplier() {
                    @Override
                    public Scorer get(long leadCost) throws IOException {
                        // Populate the segment cache only when nothing cheaper leads. Materialising
                        // every match costs a full walk of this clause's candidates; behind a
                        // cheaper clause that is more work than the query it would accelerate.
                        JoinSegmentCache segmentCache = segmentCacheable ? segmentCache() : null;
                        if (segmentCache != null) {
                            if (leadCost >= cost) {
                                DocIdSetIterator cached = segmentCache.getOrCompute(context, field, include,
                                        terms.contentHash(), terms.size(), twoPhaseIterator(context));
                                if (cached != null) {
                                    return new ConstantScoreScorer(weight, score(), scoreMode, cached);
                                }
                            } else {
                                segmentCache.recordNotLeading();
                            }
                        }
                        return scorer(context);
                    }

                    @Override
                    public long cost() {
                        return cost;
                    }
                };
            }

            /**
             * Two shapes of two-phase iterator:
             * <ul>
             * <li><b>include</b> — the approximation is the doc-values iterator ITSELF, which
             * visits only documents carrying at least one value. A document with no value can
             * never match, so this is exact, and it saves a probe for every such document: with
             * {@code DocIdSetIterator.all(maxDoc)} the confirm loop would run once per document
             * in the segment.</li>
             * <li><b>exclude</b> — a document with no value MUST match, and only the
             * all-documents iterator can propose it, so that path keeps {@code all(maxDoc)} plus
             * {@code advanceExact}.</li>
             * </ul>
             */
            @Override
            public Scorer scorer(LeafReaderContext context) throws IOException {
                return new ConstantScoreScorer(this, score(), scoreMode, twoPhaseIterator(context));
            }

            private TwoPhaseIterator twoPhaseIterator(LeafReaderContext context) throws IOException {
                final SortedNumericDocValues values = DocValues.getSortedNumeric(context.reader(), field);
                final TwoPhaseIterator twoPhase;
                if (include) {
                    twoPhase = new TwoPhaseIterator(values) {
                        @Override
                        public boolean matches() throws IOException {
                            // Positioned by the approximation: no advanceExact here.
                            int n = values.docValueCount();
                            for (int i = 0; i < n; i++) {
                                long v = values.nextValue();
                                if (v >= Integer.MIN_VALUE && v <= Integer.MAX_VALUE && terms.contains((int) v)) {
                                    return true;
                                }
                            }
                            return false;
                        }

                        @Override
                        public float matchCost() {
                            return 1f; // one bitmap probe; the doc-values read already happened
                        }
                    };
                } else {
                    final DocIdSetIterator approximation = DocIdSetIterator.all(context.reader().maxDoc());
                    twoPhase = new TwoPhaseIterator(approximation) {
                        @Override
                        public boolean matches() throws IOException {
                            if (!values.advanceExact(approximation.docID())) {
                                return true; // no value: excluded-from-nothing, so it matches
                            }
                            int n = values.docValueCount();
                            for (int i = 0; i < n; i++) {
                                long v = values.nextValue();
                                if (v >= Integer.MIN_VALUE && v <= Integer.MAX_VALUE && terms.contains((int) v)) {
                                    return false;
                                }
                            }
                            return true;
                        }

                        @Override
                        public float matchCost() {
                            return 2f; // one doc-values advance + one bitmap probe
                        }
                    };
                }
                return twoPhase;
            }

            @Override
            public boolean isCacheable(LeafReaderContext ctx) {
                // The set is external to the segment, but equals/hashCode are keyed on its content,
                // so a cache entry can only ever be hit by the same set again (see class doc).
                // A query that opted out of caching says no here too, so Elasticsearch's own query
                // cache does not retain it either.
                return segmentCacheable && DocValues.isCacheable(ctx, field);
            }
        };
    }

    @Override
    public String toString(String f) {
        return "BitmapTermsQuery(" + field + (include ? " in " : " not in ") + terms.size() + " terms"
                + (segmentCacheable ? "" : ", segment_cache=false") + ")";
    }

    @Override
    public void visit(QueryVisitor visitor) {
        visitor.visitLeaf(this);
    }

    @Override
    public boolean equals(Object obj) {
        if (!sameClassAs(obj)) {
            return false;
        }
        BitmapTermsQuery other = (BitmapTermsQuery) obj;
        return include == other.include && segmentCacheable == other.segmentCacheable
                && field.equals(other.field) && sameSet(terms, other.terms);
    }

    /** Identity first (the common case: one cached instance per node), content hash otherwise. */
    private static boolean sameSet(Collected a, Collected b) {
        return a == b || (a.size() == b.size() && a.contentHash() == b.contentHash());
    }

    @Override
    public int hashCode() {
        int h = 31 * classHash() + field.hashCode();
        h = 31 * h + Long.hashCode(terms.contentHash());
        h = 31 * h + (include ? 1 : 0);
        return 31 * h + (segmentCacheable ? 1 : 0);
    }
}
