package com.credplatform.elasticsearch.join;

import java.io.IOException;
import java.util.List;
import java.util.Map;

import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.apache.lucene.search.FieldDoc;
import org.elasticsearch.index.fielddata.ScriptDocValues;
import org.elasticsearch.script.DocReader;
import org.elasticsearch.script.NumberSortScript;
import org.elasticsearch.script.StringSortScript;
import org.elasticsearch.search.lookup.SearchLookup;

import com.credplatform.elasticsearch.util.SearchUtil;
import com.credplatform.elasticsearch.CrossIndexJoinPlugin;
import com.credplatform.elasticsearch.util.SortValueEncoder;

public class JoinSortFactory extends AbstractBaseJoinFactory
        implements NumberSortScript.Factory, StringSortScript.Factory {

    private static final Logger logger = LogManager.getLogger(JoinSortFactory.class);

    public static final String NAME = "join_sort";

    /**
     * The sort value for a primary document this join does not order — it carries no join
     * key, or its key is outside the collected sort page. {@code SearchInterceptor} recognises
     * it when it rebuilds a {@code search_after} cursor and reads THIS constant, so the two
     * cannot drift.
     */
    public static final String MISSING_SORT_VALUE = "-";

    public JoinSortFactory(CrossIndexJoinPlugin plugin) {
        super(plugin);
    }

    @Override
    public boolean isResultDeterministic() {
        return true;
    }

    @SuppressWarnings({ "unchecked", "rawtypes" })
    private void validate(Map<String, Object> params) {
        if (params.get("sort") == null || !(params.get("sort") instanceof List)
                || ((List<Map<String, Object>>) params.get("sort")).isEmpty()) {
            throw new IllegalArgumentException(
                    "Missing or invalid parameter [sort]");
        }

        if (!(((List) params.get("sort")).get(0) instanceof Map)) {
            throw new IllegalArgumentException(
                    "Parameter [sort] should be a JSON array of objects");
        }
    }

    @Override
    public org.elasticsearch.script.NumberSortScript.LeafFactory newFactory(Map<String, Object> params,
            SearchLookup lookup) {
        validate(params);
        return new NumberJoinSortLeafFactory(params, lookup, createJoinSortIndexContext(params));
    }

    @Override
    public org.elasticsearch.script.StringSortScript.LeafFactory newFactory(Map<String, Object> params) {
        validate(params);
        return new StringJoinSortLeafFactory(params, createJoinSortIndexContext(params));
    }

    private static abstract class AbstractJoinSortLeafFactory {
        final Map<String, Object> params;

        final JoinSortIndexContext joinSortIndexContext;
        final String primaryField;

        private AbstractJoinSortLeafFactory(Map<String, Object> params,
                JoinSortIndexContext joinSortIndexContext) {
            this.params = params;
            this.joinSortIndexContext = joinSortIndexContext;
            this.primaryField = joinSortIndexContext.getPrimaryIndexField();
        }

        public boolean needs_score() {
            return false;
        }

        ScriptDocValues<?> getDocValues(DocReader docReader) {
            return docReader.doc().get(primaryField);
        }

        int getPrimaryId(DocReader docReader) {
            ScriptDocValues<?> docValues = docReader.doc().get(primaryField);

            Object v = docValues.get(0);

            if (!(v instanceof Number)) {
                throw new IllegalArgumentException("Field [" + primaryField + "] is not a number");
            }

            return SearchUtil.toJoinKey(((Number) v).longValue(), primaryField);

        }
    }

    private static class NumberJoinSortLeafFactory extends AbstractJoinSortLeafFactory
            implements org.elasticsearch.script.NumberSortScript.LeafFactory {
        final SearchLookup lookup;

        private NumberJoinSortLeafFactory(Map<String, Object> params, SearchLookup lookup,
                JoinSortIndexContext joinSortIndexContext) {
            super(params, joinSortIndexContext);
            this.lookup = lookup;
        }

        @Override
        public NumberSortScript newInstance(DocReader docReader) throws IOException {
            // collect from index in order to calculate the sort values
            joinSortIndexContext.collect();

            if (logger.isTraceEnabled()) {
                logger.trace("Going to return NumberSortScript using docReader={} and context={}",
                        docReader.hashCode(), joinSortIndexContext.getAlias());
            }

            return new NumberSortScript(params, lookup, docReader) {

                @Override
                public double execute() {
                    ScriptDocValues<?> docValues = getDocValues(docReader);

                    if (docValues.isEmpty()) {
                        return Double.NaN;
                    }

                    int id = getPrimaryId(docReader);

                    double sortValue = joinSortIndexContext.getOrder(id);

                    return sortValue != -1 ? 0 : Double.NaN; // return 0 to always compare using the remaining sort
                                                             // values
                }
            };
        }
    }

    private static class StringJoinSortLeafFactory extends AbstractJoinSortLeafFactory
            implements org.elasticsearch.script.StringSortScript.LeafFactory {

        private final Integer sortPosition;

        private StringJoinSortLeafFactory(Map<String, Object> params,
                JoinSortIndexContext joinSortIndexContext) {
            super(params, joinSortIndexContext);
            sortPosition = (Integer) params.get("sort_position");
        }

        @Override
        public StringSortScript newInstance(DocReader docReader) throws IOException {
            // probably not needed, it will will already collected by the numeric sort
            // executed before
            joinSortIndexContext.collect();

            return new StringSortScript(params, docReader) {

                @Override
                public String execute() {
                    ScriptDocValues<?> docValues = getDocValues(docReader);

                    // A primary document with no join key at all. It is NOT ordered by this
                    // sort, but it must still produce a value: Elasticsearch feeds string
                    // sort values straight into Lucene's BytesRef comparator, which NPEs on
                    // null ("Cannot invoke CharSequence.length() because text is null") and
                    // fails every shard. The companion NUMBER sort — always first, always
                    // ASC — already returned NaN for this document, and NaN compares greater
                    // than every real value, so it lands last regardless of what we return
                    // here; MISSING_SORT_VALUE only has to be non-null and stable.
                    if (docValues.isEmpty()) {
                        return MISSING_SORT_VALUE;
                    }

                    int primaryId = getPrimaryId(docReader);

                    FieldDoc doc = joinSortIndexContext.getSortValues(primaryId);
                    return doc != null ? encodeToString(doc, sortPosition) : MISSING_SORT_VALUE;
                }

            };
        }

        private String encodeToString(FieldDoc doc, int sortPosition) {
            return encodeSortValue(doc, sortPosition);
        }
    }

    private static String encodeSortValue(FieldDoc doc, int sortPosition) {
        return SortValueEncoder.encodeSortValue(doc, sortPosition);
    }
}