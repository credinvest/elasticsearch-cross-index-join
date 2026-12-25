package com.credplatform.elasticsearch.util;

import java.io.IOException;
import java.util.Arrays;
import java.util.Collections;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.Function;

import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.apache.lucene.index.DocValues;
import org.apache.lucene.index.DocValuesType;
import org.apache.lucene.index.FieldInfo;
import org.apache.lucene.index.IndexReader;
import org.apache.lucene.index.LeafReader;
import org.apache.lucene.index.LeafReaderContext;
import org.apache.lucene.index.NumericDocValues;
import org.apache.lucene.index.SortedNumericDocValues;
import org.apache.lucene.search.BooleanClause;
import org.apache.lucene.search.BooleanQuery;
import org.apache.lucene.search.CollectionTerminatedException;
import org.apache.lucene.search.Collector;
import org.apache.lucene.search.FieldDoc;
import org.apache.lucene.search.LeafCollector;
import org.apache.lucene.search.Query;
import org.apache.lucene.search.Scorable;
import org.apache.lucene.search.ScoreDoc;
import org.apache.lucene.search.ScoreMode;
import org.apache.lucene.search.TopDocs;
import org.elasticsearch.common.lucene.search.Queries;
import org.elasticsearch.index.IndexService;
import org.elasticsearch.index.engine.Engine.Searcher;
import org.elasticsearch.index.fieldvisitor.LeafStoredFieldLoader;
import org.elasticsearch.index.fieldvisitor.StoredFieldLoader;
import org.elasticsearch.index.mapper.SourceLoader;
import org.elasticsearch.index.query.QueryBuilder;
import org.elasticsearch.index.query.QueryBuilders;
import org.elasticsearch.index.query.SearchExecutionContext;
import org.elasticsearch.index.shard.IndexShard;
import org.elasticsearch.index.shard.ShardId;
import org.elasticsearch.search.lookup.Source;
import org.elasticsearch.search.sort.SortAndFormats;
import org.elasticsearch.search.sort.SortBuilder;

import com.credplatform.elasticsearch.join.CollectIndexContext;
import com.credplatform.elasticsearch.join.CollectIndexContext.SearchAfterInfo;

public abstract class SearchUtil {

    private static final Logger logger = LogManager.getLogger(SearchUtil.class);

    private static final Set<String> INTEGER_NUMERIC_TYPES = new HashSet<>(
            Arrays.asList("long", "integer", "short", "byte", "unsigned_long"));

    private static final SourceLoader SOURCE_LOADER = new SourceLoader() {
        @Override
        public boolean reordersFieldValues() {
            return false;
        }

        @Override
        public Leaf leaf(LeafReader reader, int[] docIdsInLeaf) {
            return (storedFieldLoader, docId) -> Source.fromBytes(storedFieldLoader.source());
        }

        @Override
        public Set<String> requiredStoredFields() {
            return Set.of();
        }
    };

    private static class LuceneSearchContext implements AutoCloseable {
        String indexName;
        String fieldName;
        IndexService indexService;
        IndexShard indexShard;
        ShardId shardId;
        QueryBuilder queryBuilder;
        List<SortBuilder<?>> sortBuilders;
        SearchAfterInfo searchAfter;
        int maxItems;
        TopDocs sortedDocs;
        AtomicLong totalCount = new AtomicLong(0);
        StoredFieldLoader storeFieldLoader;
        SourceLoader sourceLoader;
        ShardContext shardContext;

        boolean hasSort() {
            return sortBuilders != null && !sortBuilders.isEmpty();
        }

        @Override
        public void close() {
            if (this.shardContext != null) {
                try {
                    this.shardContext.searcher.close();
                } catch (RuntimeException e) {
                    logger.error(
                            "Failed to close searcher for shard " + shardContext.shardId + " of index " + indexName, e);
                }
            }
        }
    }

    private static class ShardContext {
        IndexShard indexShard;
        int shardId;
        Searcher searcher;
        SearchExecutionContext searchExecutionContext;
        Query luceneQuery;
        List<LeafReaderContext> readerLeaves;
        AtomicLong shardCount = new AtomicLong(0);

        LeafReaderContext findReader(int docId) {
            int low = 0;
            int high = readerLeaves.size() - 1;

            while (low <= high) {
                int mid = (low + high) >>> 1;
                final LeafReaderContext ctx = readerLeaves.get(mid);
                final int midDocBase = ctx.docBase;

                if (docId >= midDocBase + ctx.reader().maxDoc()) {
                    low = mid + 1;
                } else if (docId < midDocBase) {
                    high = mid - 1;
                } else {
                    return readerLeaves.get(mid);
                }
            }
            return null;
        }
    }

    public static Integer extractDocNumericValue(IndexReader indexReader, int docId, String fieldName)
            throws IOException {
        for (LeafReaderContext context : indexReader.leaves()) {
            int docBase = context.docBase;
            if (docId >= docBase && docId < docBase + context.reader().maxDoc()) {
                int leafDocId = docId - docBase;
                return extractDocNumericValue(context, leafDocId, fieldName);
            }
        }
        return null;
    }

    public static Integer extractDocNumericValue(LeafReaderContext context, int docId, String fieldName)
            throws IOException {
        NumericFieldExtractor numericFieldExtractor = getNumericFieldExtractor(context, fieldName);

        if (!numericFieldExtractor.hasField()) {
            return null;
        }
        Long v = numericFieldExtractor.advanceAndGetValue(docId);
        return v != null ? toJoinKey(v, fieldName) : null;
    }

    /** Key sets hold 32-bit ids. Refuse a larger one: cut down, it would match another document. */
    public static int toJoinKey(long value, String fieldName) {
        if (value != (int) value) {
            throw new IllegalArgumentException(
                    "Join key [" + value + "] in field [" + fieldName + "] does not fit in 32 bits");
        }
        return (int) value;
    }

    public static NumericFieldExtractor getNumericFieldExtractor(LeafReaderContext context, String fieldName) {
        return new NumericFieldExtractor(context, fieldName);
    }

    public static void collectTerms(
            CollectIndexContext collectIndexContext,
            StoppableShardConsumer<Long> consumer) {
        collectTerms(collectIndexContext, null, consumer);
    }

    public static void collectTerms(
            CollectIndexContext collectIndexContext,
            QueryBuilder queryBuilder,
            StoppableShardConsumer<Long> consumer) {

        try (LuceneSearchContext context = new LuceneSearchContext()) {
            context.indexName = collectIndexContext.indexName;
            context.fieldName = collectIndexContext.fieldName;
            context.queryBuilder = queryBuilder != null ? queryBuilder : collectIndexContext.queryBuilder;
            context.sortBuilders = collectIndexContext.sortBuilders;
            context.searchAfter = collectIndexContext.getSearchAfter();
            context.maxItems = collectIndexContext.getCollectMaxItems();
            context.indexService = collectIndexContext.getIndexService();
            context.indexShard = collectIndexContext.getIndexShard();
            context.shardId = collectIndexContext.getShardId();
            context.storeFieldLoader = collectIndexContext.fetchSource != null
                    ? StoredFieldLoader.create(collectIndexContext.fetchSource.fetchSource(), Collections.emptySet())
                    : null;
            context.sourceLoader = collectIndexContext.fetchSource != null ? SOURCE_LOADER : null;

            loadShardContext(context);

            validateInput(context);

            context.sortedDocs = getSortDocs(context);

            try {
                Function<LeafReaderContext, LeafCollectorWithFieldDoc> leafCollectorFactory = createLeafCollector(
                        context, consumer);

                // if we have a sort, the approach is different
                if (context.sortedDocs != null) {
                    collectSorted(context, consumer);
                } else {
                    context.shardContext.searcher.search(context.shardContext.luceneQuery, new Collector() {
                        @Override
                        public ScoreMode scoreMode() {
                            return ScoreMode.TOP_DOCS;
                        }

                        @Override
                        public LeafCollector getLeafCollector(LeafReaderContext context) throws IOException {
                            return leafCollectorFactory.apply(context);
                        }
                    });
                }
            } catch (IOException e) {
                throw new RuntimeException(
                        "Failed to collect terms for index: " + context.indexName + ", shard: " + context.shardId, e);
            }
        }
    }

    /**
     * Upper bound on join-index rows one sorted collect reads while looking for enough distinct
     * join keys (see {@link #collectSorted}). Past it the page is returned short, which the
     * callers already treat as "not full": no primary pruning, the shortfall sorts last.
     */
    static final int SORTED_COLLECT_MAX_DOCS = 500_000;

    /**
     * Collects the top {@code maxItems} DISTINCT join keys in sort order, handing each row to
     * {@code consumer} in SORT order. Two traps to avoid here:
     *
     * <ul>
     * <li><b>Rows, not keys.</b> Lucene returns the top N ROWS. A join index with several rows
     * per key (several orders per customer, say) then yields fewer than N keys,
     * the page is short, the primary is not pruned, and primaries whose key missed the page sort
     * last — out of order, and unreachable through {@code search_after}. Fetch further sorted
     * batches with {@code searchAfter} until N distinct keys are in hand (bounded by
     * {@link #SORTED_COLLECT_MAX_DOCS}).</li>
     * <li><b>Backwards doc values.</b> Doc-values iterators are forward-only, but sorted hits
     * arrive in sort order, so within a segment their doc ids go backwards and
     * {@code advanceExact} on an earlier doc is outside its contract: Lucene asserts in tests,
     * and otherwise a sparse field — any index with nested documents, or a join field some
     * documents lack — returns a wrong or missing key. Each batch is read in DOC order first.</li>
     * </ul>
     */
    private static void collectSorted(LuceneSearchContext context, StoppableShardConsumer<Long> consumer)
            throws IOException {
        final int wantedKeys = context.maxItems;
        final SortAndFormats sort = getLuceneSort(context);
        final Set<Long> distinctKeys = new HashSet<>();

        TopDocs batch = context.sortedDocs;
        int requested = wantedKeys;
        long scanned = 0;
        while (true) {
            final ScoreDoc[] hits = batch.scoreDocs;
            deliverInSortOrder(context, consumer, hits, distinctKeys, wantedKeys);
            scanned += hits.length;

            if (wantedKeys <= 0 || sort == null || hits.length == 0 || hits.length < requested
                    || distinctKeys.size() >= wantedKeys || scanned >= SORTED_COLLECT_MAX_DOCS) {
                if (wantedKeys > 0 && distinctKeys.size() < wantedKeys && scanned >= SORTED_COLLECT_MAX_DOCS) {
                    logger.warn("Sorted collect on shard [{}] of index {} stopped after {} rows with {} of {} join keys",
                            context.shardContext.shardId, context.indexName, scanned, distinctKeys.size(), wantedKeys);
                }
                return;
            }
            // Grow geometrically: when a few keys are still missing behind many rows of keys
            // already in hand, a fixed refill would re-run the query thousands of times; doubling
            // keeps the number of passes logarithmic in the rows scanned.
            requested = (int) Math.min(SORTED_COLLECT_MAX_DOCS - scanned,
                    Math.max(2L * requested, 2L * (wantedKeys - distinctKeys.size())));
            batch = context.shardContext.searcher.searchAfter((FieldDoc) hits[hits.length - 1],
                    context.shardContext.luceneQuery, requested, sort.sort);
            for (ScoreDoc doc : batch.scoreDocs) {
                doc.shardIndex = context.shardId.getId();
            }
        }
    }

    /**
     * Reads {@code hits}' keys in doc order, then hands the rows out in the given (sort) order.
     * {@code _source} is loaded only for the rows that can still make the page — the first row of
     * a key not yet seen, while fewer than {@code wantedKeys} keys are in hand — again in doc
     * order: every other row is one the sorting collector drops, and later refill batches are
     * mostly such rows.
     */
    private static void deliverInSortOrder(LuceneSearchContext context, StoppableShardConsumer<Long> consumer,
            ScoreDoc[] hits, Set<Long> distinctKeys, int wantedKeys) throws IOException {
        final int n = hits.length;
        final Integer[] byDoc = new Integer[n];
        for (int i = 0; i < n; i++) {
            byDoc[i] = i;
        }
        Arrays.sort(byDoc, Comparator.comparingInt(i -> hits[i].doc));

        final Long[] keys = new Long[n];
        final int[] docIdsInLeaf = new int[n];
        final LeafReaderContext[] leaves = new LeafReaderContext[n];

        LeafReaderContext leaf = null;
        NumericFieldExtractor extractor = null;
        for (int i : byDoc) {
            LeafReaderContext current = context.shardContext.findReader(hits[i].doc);
            if (current != leaf) {
                leaf = current;
                extractor = new NumericFieldExtractor(leaf, context.fieldName);
            }
            leaves[i] = leaf;
            docIdsInLeaf[i] = hits[i].doc - leaf.docBase;
            keys[i] = extractor.advanceAndGetValue(docIdsInLeaf[i]);
        }

        final Source[] sources = new Source[n];
        if (context.storeFieldLoader != null && context.sourceLoader != null) {
            final boolean[] kept = new boolean[n];
            final Set<Long> seen = new HashSet<>(distinctKeys);
            for (int i = 0; i < n; i++) {
                if (keys[i] != null && (wantedKeys <= 0 || seen.size() < wantedKeys) && seen.add(keys[i])) {
                    kept[i] = true;
                }
            }
            leaf = null;
            LeafStoredFieldLoader fieldsLoader = null;
            SourceLoader.Leaf sourceLoader = null;
            for (int i : byDoc) {
                if (!kept[i]) {
                    continue;
                }
                if (leaves[i] != leaf) {
                    leaf = leaves[i];
                    fieldsLoader = context.storeFieldLoader.getLoader(leaf, null);
                    sourceLoader = context.sourceLoader.leaf(leaf.reader(), null);
                }
                fieldsLoader.advanceTo(docIdsInLeaf[i]);
                sources[i] = sourceLoader.source(fieldsLoader, docIdsInLeaf[i]);
            }
        }

        for (int i = 0; i < n; i++) {
            if (keys[i] != null) {
                distinctKeys.add(keys[i]);
            }
            long position = context.shardContext.shardCount.getAndIncrement();
            consumer.accept(context.shardContext.shardId, docIdsInLeaf[i], keys[i], (int) position,
                    (FieldDoc) hits[i], sources[i]);
            context.totalCount.incrementAndGet();
        }
    }

    private static Function<LeafReaderContext, LeafCollectorWithFieldDoc> createLeafCollector(
            LuceneSearchContext context, StoppableShardConsumer<Long> consumer) {
        return (leafContext) -> {
            try {

                LeafStoredFieldLoader fieldsLoader = context.storeFieldLoader != null
                        ? context.storeFieldLoader.getLoader(leafContext, null)
                        : null;

                SourceLoader.Leaf sourceLoader = context.sourceLoader != null
                        ? context.sourceLoader.leaf(leafContext.reader(), null)
                        : null;

                final NumericFieldExtractor numericFieldExtractor = new NumericFieldExtractor(leafContext,
                        context.fieldName);

                return new LeafCollectorWithFieldDoc() {
                    @Override
                    public void setScorer(Scorable scorer) throws IOException {
                    }

                    @Override
                    public void collect(int docId) throws IOException {
                        collect(docId, null);
                    }

                    @Override
                    public void collect(int docId, FieldDoc sortingDoc) throws IOException {

                        Source source = null;

                        if (sourceLoader != null && fieldsLoader != null) {
                            fieldsLoader.advanceTo(docId);
                            source = sourceLoader.source(fieldsLoader, docId);
                        }

                        long position = context.shardContext.shardCount.getAndIncrement();

                        boolean shouldStop = !consumer.accept(context.shardContext.shardId,
                                docId,
                                numericFieldExtractor.advanceAndGetValue(docId),
                                (int) position, sortingDoc, source);

                        context.totalCount.incrementAndGet();

                        // break as we don't catch the exception in sorting mode
                        if (context.sortedDocs != null) {
                            return;
                        }

                        if (shouldStop) {
                            logger.warn(
                                    "Interrupting searching on shard [{}] of index {} as consumer requested to stop (current: {})",
                                    context.shardContext.shardId,
                                    context.indexName, context.totalCount);
                            throw new CollectionTerminatedException();
                        }

                        if (context.maxItems > 0 && context.totalCount.get() >= context.maxItems) {
                            logger.warn(
                                    "Interrupting searching on shard [{}] of index {} as max limit of {} items was reached (current: {})",
                                    context.shardContext.shardId,
                                    context.indexName, context.maxItems, context.totalCount);
                            throw new CollectionTerminatedException();
                        }
                    }
                };
            } catch (IOException e) {
                throw new RuntimeException("Failed to collect terms for field " + context.fieldName, e);
            }
        };
    }

    @SuppressWarnings("unchecked")
    private static void validateInput(LuceneSearchContext context) {
        Map<String, Map<String, Object>> properties = (Map<String, Map<String, Object>>) context.indexService
                .getMetadata()
                .mapping().sourceAsMap()
                .get("properties");

        Map<String, Object> mappingInfo = properties != null ? properties.get(context.fieldName) : null;

        if (mappingInfo == null) {
            throw new IllegalArgumentException(
                    "Field [" + context.fieldName + "] not found in index " + context.indexName);
        }

        if (!INTEGER_NUMERIC_TYPES.contains(mappingInfo.get("type"))) {
            throw new IllegalArgumentException(
                    "Field [" + context.fieldName + "] is not a numeric type in index " + context.indexName);
        }
    }

    private static TopDocs getSortDocs(LuceneSearchContext context) {
        SortAndFormats luceneSort = getLuceneSort(context);

        if (luceneSort == null) {
            return null;
        }
        try {

            Query luceneQuery = getLuceneQuery(context);

            final TopDocs topDocs = context.searchAfter != null
                    ? context.shardContext.searcher.searchAfter(context.searchAfter.fieldDoc, luceneQuery,
                            context.maxItems,
                            luceneSort.sort)
                    : context.shardContext.searcher.search(luceneQuery, context.maxItems, luceneSort.sort);

            for (ScoreDoc doc : topDocs.scoreDocs) {
                doc.shardIndex = context.shardId.getId();
            }

            return topDocs;

        } catch (IOException e) {
            throw new RuntimeException(
                    "Failed to get sorting docs from shard " + context.shardId + " of index " + context.indexName,
                    e);
        }
    }

    private static void loadShardContext(LuceneSearchContext context) {
        context.shardContext = new ShardContext();
        context.shardContext.shardId = context.shardId.getId();
        try {
            context.shardContext.indexShard = context.indexShard;
            context.shardContext.searcher = context.shardContext.indexShard.acquireSearcher("idsCollector");
            context.shardContext.searchExecutionContext = context.indexService.newSearchExecutionContext(
                    context.shardContext.shardId,
                    0,
                    context.shardContext.searcher, () -> System.currentTimeMillis(), null, Collections.emptyMap());

            context.shardContext.readerLeaves = context.shardContext.searcher.getIndexReader().leaves();

            context.shardContext.luceneQuery = getLuceneQuery(context);
        } catch (IOException e) {
            throw new RuntimeException(
                    "Failed to load shard context for for shard [" + context.shardContext.shardId + "] of index "
                            + context.indexName,
                    e);
        }
    }

    private static SortAndFormats getLuceneSort(LuceneSearchContext context) {
        try {
            return context.hasSort()
                    ? SortBuilder.buildSort(context.sortBuilders, context.shardContext.searchExecutionContext)
                            .orElse(null)
                    : null;
        } catch (IOException e) {
            throw new RuntimeException("Failed to get sort for index " + context.indexName, e);
        }
    }

    private static Query getLuceneQuery(LuceneSearchContext context)
            throws IOException {
        QueryBuilder queryBuilder = context.queryBuilder != null ? context.queryBuilder
                : QueryBuilders.matchAllQuery();
        queryBuilder = queryBuilder.rewrite(context.shardContext.searchExecutionContext);
        Query query = queryBuilder.toQuery(context.shardContext.searchExecutionContext);

        // A collect runs its Lucene query straight on the shard searcher, so unlike a normal
        // search it would also see the hidden NESTED Lucene documents: a person with two
        // nested jobs is three documents to `match_all`. Elasticsearch fences those off for
        // every top-level search with exactly this filter; do the same here, so collected
        // values and matched-document counts are about root documents, as callers expect.
        return new BooleanQuery.Builder()
                .add(query, BooleanClause.Occur.FILTER)
                .add(Queries.newNonNestedFilter(context.shardContext.searchExecutionContext.indexVersionCreated()),
                        BooleanClause.Occur.FILTER)
                .build();
    }

    private interface LeafCollectorWithFieldDoc extends LeafCollector {
        public void collect(int doc, FieldDoc sortingDoc) throws IOException;
    }

    @FunctionalInterface
    public interface StoppableShardConsumer<T> {
        boolean accept(int shardId, int docId, T t, int position, FieldDoc sortingDoc, Source source);
    }

    public static class NumericFieldExtractor {

        private LeafReader leafReader;
        private FieldInfo fieldInfo;
        private String fieldName;

        private NumericDocValues numericValues;
        private SortedNumericDocValues sortedNumericValues;

        private boolean advanced;

        NumericFieldExtractor(LeafReaderContext leafContext, String fieldName) {
            this.leafReader = leafContext.reader();
            this.fieldInfo = leafContext.reader().getFieldInfos().fieldInfo(fieldName);
            this.fieldName = fieldName;

            if (fieldInfo == null) {
                return;
            }

            DocValuesType type = fieldInfo.getDocValuesType();

            try {
                switch (type) {
                    case NUMERIC:
                        this.numericValues = DocValues.getNumeric(leafReader, fieldName);
                        break;
                    case SORTED_NUMERIC:
                        this.sortedNumericValues = DocValues.getSortedNumeric(leafReader, fieldName);
                        break;
                    case NONE:
                        throw new IllegalArgumentException("Field [" + fieldName + "] has no DocValues.");
                    default:
                        throw new IllegalArgumentException(
                                "Field [" + fieldName + "] has non numeric DocValues type: " + type);
                }
            } catch (IOException e) {
                throw new RuntimeException("Failed to get numeric values for field [" + fieldName + "]", e);
            }
        }

        public boolean hasField() {
            return fieldInfo != null;
        }

        public boolean advance(int docId) throws IOException {
            if (!hasField()) {
                advanced = false;
                return advanced;
            }

            DocValuesType type = fieldInfo.getDocValuesType();

            switch (type) {
                case NUMERIC:
                    advanced = numericValues.advanceExact(docId);
                    break;
                case SORTED_NUMERIC:
                    advanced = sortedNumericValues.advanceExact(docId);
                    break;
                default:
                    advanced = false;
                    break;
            }

            return advanced;
        }

        public Long advanceAndGetValue(int docId) throws IOException {
            if (!hasField() || !advance(docId)) {
                return null;
            }

            return getValue();
        }

        public Long getValue() throws IOException {
            if (!hasField() || !advanced) {
                return null;
            }

            DocValuesType type = fieldInfo.getDocValuesType();

            Long v = null;

            try {
                switch (type) {
                    case NUMERIC:
                        v = numericValues.longValue();
                        advanced = false;
                        return v;
                    case SORTED_NUMERIC:
                        v = sortedNumericValues.nextValue();
                        advanced = false;
                        return v;
                    default:
                        return null;
                }
            } catch (IOException e) {
                throw new RuntimeException("Failed to get numeric values for field [" + fieldName + "]", e);
            }
        }
    }
}
