package com.credplatform.elasticsearch.join;

import java.io.IOException;
import java.util.Map;

import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.elasticsearch.ExceptionsHelper;
import org.elasticsearch.script.DocReader;
import org.elasticsearch.script.DocValuesDocReader;
import org.elasticsearch.script.FilterScript;
import org.elasticsearch.script.FilterScript.LeafFactory;
import org.elasticsearch.search.lookup.SearchLookup;

import com.credplatform.elasticsearch.CrossIndexJoinPlugin;
import com.credplatform.elasticsearch.util.SearchUtil;
import com.credplatform.elasticsearch.util.SearchUtil.NumericFieldExtractor;

public class JoinFilterFactory extends AbstractBaseJoinFactory implements FilterScript.Factory {

    private static final Logger logger = LogManager.getLogger(JoinFilterFactory.class);

    public static final String NAME = "join_filter";

    public JoinFilterFactory(CrossIndexJoinPlugin plugin) {
        super(plugin);
    }

    @Override
    public boolean isResultDeterministic() {
        return true;
    }

    @Override
    public LeafFactory newFactory(Map<String, Object> params, SearchLookup lookup) {
        return new JoinFilterLeafFactory(params, lookup, createJoinIndexContext(params));
    }

    private static class JoinFilterLeafFactory implements LeafFactory {
        private final Map<String, Object> params;
        private final SearchLookup lookup;
        private final String opType;
        private final JoinIndexContext joinIndexContext;
        private final boolean include;
        private final boolean exclude;

        private JoinFilterLeafFactory(Map<String, Object> params, SearchLookup lookup,
                JoinIndexContext joinIndexContext) {
            this.params = params;
            this.lookup = lookup;
            this.joinIndexContext = joinIndexContext;
            this.opType = params.get("operation") != null ? params.get("operation").toString() : "include";
            this.include = opType.equals("include");
            this.exclude = !this.include;
        }

        @Override
        public FilterScript newInstance(DocReader docReader)
                throws IOException {
            // collect the join index for filtering primary
            joinIndexContext.collect();

            if (logger.isTraceEnabled()) {
                logger.trace("Going to return FilterScript using docReader={} and context={}",
                        docReader.hashCode(), joinIndexContext.getAlias());
            }

            DocValuesDocReader dvReader = ((DocValuesDocReader) docReader);

            NumericFieldExtractor numericFieldExtractor = SearchUtil
                    .getNumericFieldExtractor(dvReader.getLeafReaderContext(), joinIndexContext.getPrimaryIndexField());

            if (!numericFieldExtractor.hasField()) {
                return new FilterScript(params, lookup, docReader) {
                    @Override
                    public boolean execute() {
                        return exclude;
                    }
                };
            }

            return new FilterScript(params, lookup, docReader) {
                @Override
                public void setDocument(int docid) {
                    try {
                        numericFieldExtractor.advance(docid);
                    } catch (IOException e) {
                        throw ExceptionsHelper.convertToElastic(e);
                    }
                }

                @Override
                public boolean execute() {
                    final Long v;
                    try {
                        v = numericFieldExtractor.getValue();
                    } catch (IOException e) {
                        throw ExceptionsHelper.convertToElastic(e);
                    }

                    if (v == null || v > Integer.MAX_VALUE || v < Integer.MIN_VALUE) {
                        return exclude;
                    }

                    final int docVal = v.intValue();

                    if (exclude && joinIndexContext.containsValue(docVal)) {
                        return false;
                    } else
                        return !include || joinIndexContext.containsValue(docVal);
                }
            };
        }
    }
}