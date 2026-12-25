package com.credplatform.elasticsearch;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Map.Entry;

import org.apache.lucene.index.LeafReaderContext;
import org.elasticsearch.ExceptionsHelper;
import org.elasticsearch.common.document.DocumentField;
import org.elasticsearch.search.SearchHit;
import org.elasticsearch.search.fetch.FetchContext;
import org.elasticsearch.search.fetch.FetchSubPhase;
import org.elasticsearch.search.fetch.FetchSubPhaseProcessor;
import org.elasticsearch.search.fetch.StoredFieldsSpec;

import com.credplatform.elasticsearch.QueryExecutionContext.SecondaryHitInfo;
import com.credplatform.elasticsearch.join.CollectIndexContext;
import com.credplatform.elasticsearch.join.JoinSortIndexContext;
import com.credplatform.elasticsearch.util.QueryUtil;
import com.credplatform.elasticsearch.util.SearchUtil;

public class JoinSortFetchSubPhase implements FetchSubPhase {

    private final CrossIndexJoinPlugin plugin;

    public JoinSortFetchSubPhase(CrossIndexJoinPlugin plugin) {
        this.plugin = plugin;
    }

    @Override
    public FetchSubPhaseProcessor getProcessor(FetchContext fetchContext) throws IOException {
        QueryExecutionContext queryExecutionContext = QueryExecutionContext
                .get(this.plugin.getComponents().threadPool.getThreadContext());

        if (queryExecutionContext == null || !queryExecutionContext.hasJoinIndex()) {
            return null;
        }

        Map<CollectIndexContext, Map<Integer, List<SecondaryHitInfo>>> hitsSource = queryExecutionContext
                .getSecondaryHits(fetchContext);

        return new FetchSubPhaseProcessor() {
            @Override
            public void setNextReader(LeafReaderContext readerContext) throws IOException {
            }

            @SuppressWarnings({ "rawtypes", "unchecked" })
            @Override
            public void process(HitContext hitContext) throws IOException {
                SearchHit h = hitContext.hit();

                List<SecondaryHitInfo> hits = new ArrayList<>();

                for (Entry<CollectIndexContext, Map<Integer, List<SecondaryHitInfo>>> e : hitsSource.entrySet()) {
                    Integer primaryId = getFieldValue(hitContext,
                            QueryUtil.getScriptPrimaryJoinField(e.getKey().getParams()));
                    hits.addAll(e.getValue().getOrDefault(primaryId, Collections.emptyList()));
                }

                Map<String, List<Map<String, Object>>> secondaryHit = new LinkedHashMap<>();
                for (SecondaryHitInfo hs : hits) {
                    CollectIndexContext ctx = hs.indexContext;

                    boolean isSortIndex = ctx instanceof JoinSortIndexContext;

                    Map<String, Object> m = new LinkedHashMap<>(Map.of(
                            "_alias", ctx.getAlias(),
                            "_index", ctx.getIndexName(),
                            "_shard_id", ctx.getShardId().getId(),
                            "_primary_id", hs.primaryId,
                            "_sorted", isSortIndex));

                    if (hs.source != null && ctx.getFetchSource() != null) {
                        m.put("_source", ctx.getFetchSource().filter().filterMap(hs.source).source());
                    }

                    secondaryHit.computeIfAbsent(ctx.getAlias(), k -> new ArrayList<>()).add(m);
                }

                for (Entry<String, List<Map<String, Object>>> entry : secondaryHit.entrySet()) {
                    DocumentField customField = new DocumentField(entry.getKey(), (List) entry.getValue());
                    h.setDocumentField(customField.getName(), customField);
                }
            }

            @Override
            public StoredFieldsSpec storedFieldsSpec() {
                return StoredFieldsSpec.NO_REQUIREMENTS;
            }
        };
    }

    private Integer getFieldValue(HitContext hitContext, String field) {
        try {

            Integer v = SearchUtil.extractDocNumericValue(hitContext.readerContext().reader(), hitContext.docId(),
                    field);

            return v;
        } catch (IOException e) {
            throw ExceptionsHelper.convertToElastic(e);
        }
    }
}
