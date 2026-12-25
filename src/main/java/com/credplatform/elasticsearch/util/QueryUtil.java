package com.credplatform.elasticsearch.util;

import static com.credplatform.elasticsearch.join.AbstractBaseJoinFactory.SCRIPT_LANG;
import static com.credplatform.elasticsearch.join.CollectIndexContext.DEFAULT_PRIMARY_FIELD;

import java.io.IOException;
import java.io.InputStream;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Map.Entry;
import java.util.function.Function;

import org.elasticsearch.common.Strings;
import org.elasticsearch.common.bytes.BytesReference;
import org.elasticsearch.common.xcontent.XContentHelper;
import org.elasticsearch.index.IndexSettings;
import org.elasticsearch.index.query.BoolQueryBuilder;
import org.elasticsearch.index.query.BoostingQueryBuilder;
import org.elasticsearch.index.query.ConstantScoreQueryBuilder;
import org.elasticsearch.index.query.DisMaxQueryBuilder;
import org.elasticsearch.index.query.MatchAllQueryBuilder;
import org.elasticsearch.index.query.NestedQueryBuilder;
import org.elasticsearch.index.query.QueryBuilder;
import org.elasticsearch.index.query.QueryBuilders;
import org.elasticsearch.index.query.ScriptQueryBuilder;
import org.elasticsearch.index.query.SpanNearQueryBuilder;
import org.elasticsearch.index.query.SpanNotQueryBuilder;
import org.elasticsearch.index.query.SpanOrQueryBuilder;
import org.elasticsearch.index.query.SpanWithinQueryBuilder;
import org.elasticsearch.script.Script;
import org.elasticsearch.script.ScriptType;
import org.elasticsearch.search.DocValueFormat;
import org.elasticsearch.search.SearchHit;
import org.elasticsearch.search.SearchHits;
import org.elasticsearch.search.builder.SearchSourceBuilder;
import org.elasticsearch.search.sort.ScriptSortBuilder;
import org.elasticsearch.search.sort.SortBuilder;
import org.elasticsearch.search.sort.SortBuilders;
import org.elasticsearch.xcontent.DeprecationHandler;
import org.elasticsearch.xcontent.NamedXContentRegistry;
import org.elasticsearch.xcontent.ToXContent;
import org.elasticsearch.xcontent.XContentBuilder;
import org.elasticsearch.xcontent.XContentFactory;
import org.elasticsearch.xcontent.XContentParser;
import org.elasticsearch.xcontent.XContentParserConfiguration;
import org.elasticsearch.xcontent.XContentType;

import com.credplatform.elasticsearch.CrossIndexJoinPluginComponents;
import com.credplatform.elasticsearch.join.JoinClause;
import com.credplatform.elasticsearch.join.JoinFilterFactory;
import com.credplatform.elasticsearch.join.JoinQueryBuilder;
import com.credplatform.elasticsearch.join.JoinSortFactory;

public abstract class QueryUtil {

    public static int getDefaultPageSize() {
        return CrossIndexJoinPluginComponents.getInstance().indicesService.getIndexScopedSettings()
                .get(IndexSettings.MAX_RESULT_WINDOW_SETTING);
    }

    public static SearchSourceBuilder getSearchSourceBuilder(Map<String, Object> query, List<Map<String, Object>> sort,
            Object source,
            NamedXContentRegistry xContentRegistry) {
        try {
            Map<String, Object> params = new HashMap<>();

            if (query != null) {
                params.put("query", query);
            }

            if (sort != null) {
                params.put("sort", sort);
            }

            if (source != null) {
                params.put("_source", source);
            }

            try (XContentBuilder builder = XContentFactory.jsonBuilder()) {
                InputStream inputStream = BytesReference.bytes(builder.map(params)).streamInput();

                XContentParserConfiguration config = XContentParserConfiguration.EMPTY
                        .withRegistry(xContentRegistry)
                        .withDeprecationHandler(DeprecationHandler.THROW_UNSUPPORTED_OPERATION);

                try (XContentParser parser = XContentType.JSON.xContent()
                        .createParser(config, inputStream)) {
                    SearchSourceBuilder searchSourceBuilder = new SearchSourceBuilder();
                    searchSourceBuilder.parseXContent(parser, true);
                    return searchSourceBuilder;
                }
            }
        } catch (Exception e) {
            throw new RuntimeException("Failed to create SearchSourceBuilder: " + e.getMessage(), e);
        }
    }

    public static void appendScriptFilterToSourceBuilder(SearchSourceBuilder source, Map<String, Object> params) {
        ScriptQueryBuilder filterFromSortScript = QueryBuilders
                .scriptQuery(new Script(ScriptType.INLINE, SCRIPT_LANG, JoinFilterFactory.NAME,
                        params));
        appendFilterToSourceBuilder(source, filterFromSortScript);
    }

    public static void appendFilterToSourceBuilder(SearchSourceBuilder source, QueryBuilder filter) {
        source.query(appendFilterToQueryBuilder(source.query(), filter));
    }

    public static QueryBuilder appendFilterToQueryBuilder(QueryBuilder query, QueryBuilder filter) {
        if (query == null) {
            query = QueryBuilders.matchAllQuery();
        }

        if (query instanceof MatchAllQueryBuilder) {
            query = filter;
        } else {
            query = QueryBuilders.boolQuery().filter(query).filter(filter);
        }
        return query;
    }

    public static QueryBuilder filterOutNested(QueryBuilder query) {
        if (query == null) {
            query = QueryBuilders.matchAllQuery();
        }

        QueryBuilder isNested = QueryBuilders.existsQuery("_parent");

        if (query instanceof MatchAllQueryBuilder) {
            return QueryBuilders.boolQuery()
                    .mustNot(isNested);
        } else {
            return QueryBuilders.boolQuery()
                    .filter(query)
                    .mustNot(isNested); // remove nested
        }
    }

    public static String getScriptAlias(ScriptQueryBuilder script) {
        return getScriptAlias(script.script().getParams());
    }

    public static String getScriptAlias(ScriptSortBuilder script) {
        return getScriptAlias(script.script().getParams());
    }

    public static String getScriptAlias(Script script) {
        return getScriptAlias(script.getParams());
    }

    public static String getScriptAlias(Map<String, Object> params) {
        String alias = (String) params.get("alias");
        if (alias == null) {
            alias = (String) params.get("index_name");
        }
        return alias;
    }

    public static String getScriptPrimaryJoinField(Map<String, Object> params) {
        return params.getOrDefault("primary_field", DEFAULT_PRIMARY_FIELD).toString();
    }

    public static ScriptSortBuilder enrichScriptSortBuilder(ScriptSortBuilder scriptSort,
            Function<Map<String, Object>, Map<String, Object>> paramsFunction) {
        return SortBuilders
                .scriptSort(QueryUtil.enrichScript(scriptSort.script(), paramsFunction), scriptSort.type())
                .order(scriptSort.order());
    }

    public static Script enrichScript(Script script) {
        return enrichScript(script, null);
    }

    public static Script enrichScript(Script script,
            Function<Map<String, Object>, Map<String, Object>> paramsFunction) {
        if (paramsFunction == null) {
            paramsFunction = m -> m;
        }

        return new Script(
                script.getType(),
                script.getLang(),
                script.getIdOrCode(),
                paramsFunction
                        .apply(script.getOptions() != null ? new HashMap<>(script.getParams()) : new HashMap<>()));
    }

    public static boolean hasJoinScripts(SearchSourceBuilder source) {
        return source != null && (isScriptSort(source.sorts()) || isScriptJoin(source.query()));
    }

    /**
     * Every join filter clause under {@code query}, whichever syntax it uses — the
     * {@code join_filter} script or the native {@code index_join} query.
     */
    public static List<JoinClause> findJoinClauses(QueryBuilder query) {
        List<JoinClause> results = new ArrayList<>();
        if (query != null) {
            findJoinClausesRecursive(query, results);
        }
        return results;
    }

    private static void findJoinClausesRecursive(QueryBuilder queryBuilder, List<JoinClause> results) {
        if (queryBuilder == null) {
            return;
        }
        if (queryBuilder instanceof ScriptQueryBuilder s) {
            if (isScriptJoin(s, null)) {
                results.add(JoinClause.fromScript(s));
            }
            return;
        }
        if (queryBuilder instanceof JoinQueryBuilder j) {
            results.add(JoinClause.fromNative(j));
            return;
        }
        for (QueryBuilder child : children(queryBuilder)) {
            findJoinClausesRecursive(child, results);
        }
    }

    private static List<QueryBuilder> children(QueryBuilder queryBuilder) {
        List<QueryBuilder> children = new ArrayList<>();
        if (queryBuilder instanceof BoolQueryBuilder b) {
            children.addAll(b.must());
            children.addAll(b.should());
            children.addAll(b.mustNot());
            children.addAll(b.filter());
        } else if (queryBuilder instanceof BoostingQueryBuilder b) {
            children.add(b.positiveQuery());
            children.add(b.negativeQuery());
        } else if (queryBuilder instanceof ConstantScoreQueryBuilder c) {
            children.add(c.innerQuery());
        } else if (queryBuilder instanceof DisMaxQueryBuilder d) {
            children.addAll(d.innerQueries());
        } else if (queryBuilder instanceof NestedQueryBuilder n) {
            children.add(n.query());
        } else if (queryBuilder instanceof SpanNearQueryBuilder sn) {
            children.addAll(sn.clauses());
        } else if (queryBuilder instanceof SpanNotQueryBuilder sn) {
            children.add(sn.includeQuery());
            children.add(sn.excludeQuery());
        } else if (queryBuilder instanceof SpanOrQueryBuilder so) {
            children.addAll(so.clauses());
        } else if (queryBuilder instanceof SpanWithinQueryBuilder sw) {
            children.add(sw.bigQuery());
            children.add(sw.littleQuery());
        }
        return children;
    }

    /**
     * Rewrites every {@code join_filter} script clause under {@code query} to the native
     * {@code index_join} query, preserving boost and name. Wrappers whose inner query changed are
     * rebuilt (bool clauses in place; nested / constant_score / boosting / dis_max by copy);
     * anything this does not know how to rebuild keeps its script clauses, which still work.
     */
    public static QueryBuilder rewriteJoinScriptsToNative(QueryBuilder query) {
        if (query == null) {
            return null;
        }
        if (query instanceof ScriptQueryBuilder s) {
            if (!isScriptJoin(s, null)) {
                return query;
            }
            Map<String, Object> params = s.script().getParams();
            for (Object v : params.values()) {
                if (v instanceof java.util.function.Supplier) {
                    return query; // internal, in-process clause; leave it
                }
            }
            JoinQueryBuilder rewritten = new JoinQueryBuilder(params);
            rewritten.boost(s.boost());
            if (s.queryName() != null) {
                rewritten.queryName(s.queryName());
            }
            return rewritten;
        }
        if (query instanceof BoolQueryBuilder b) {
            rewriteInPlace(b.must());
            rewriteInPlace(b.should());
            rewriteInPlace(b.mustNot());
            rewriteInPlace(b.filter());
            return b;
        }
        if (query instanceof NestedQueryBuilder n) {
            QueryBuilder inner = rewriteJoinScriptsToNative(n.query());
            if (inner == n.query()) {
                return n;
            }
            // NestedQueryBuilder exposes no path() getter in 8.11 (private field, and reflection
            // into server classes is not something a plugin should lean on), so read it off the
            // builder's own XContent. This serialises the nested SUBTREE, once per request at the
            // coordinator, only for nested wrappers that actually contain a join script — a few
            // clauses, microseconds. Callers that send index_join natively skip the rewrite
            // altogether.
            Object nestedBody = queryBuilderToMap(n).get(NestedQueryBuilder.NAME);
            String path = nestedBody instanceof Map ? String.valueOf(((Map<?, ?>) nestedBody).get("path")) : null;
            if (path == null) {
                return n;
            }
            NestedQueryBuilder copy = new NestedQueryBuilder(path, inner, n.scoreMode())
                    .ignoreUnmapped(n.ignoreUnmapped());
            if (n.innerHit() != null) {
                copy.innerHit(n.innerHit());
            }
            copy.boost(n.boost());
            if (n.queryName() != null) {
                copy.queryName(n.queryName());
            }
            return copy;
        }
        if (query instanceof ConstantScoreQueryBuilder c) {
            QueryBuilder inner = rewriteJoinScriptsToNative(c.innerQuery());
            if (inner == c.innerQuery()) {
                return c;
            }
            ConstantScoreQueryBuilder copy = new ConstantScoreQueryBuilder(inner);
            copy.boost(c.boost());
            if (c.queryName() != null) {
                copy.queryName(c.queryName());
            }
            return copy;
        }
        if (query instanceof BoostingQueryBuilder b) {
            QueryBuilder pos = rewriteJoinScriptsToNative(b.positiveQuery());
            QueryBuilder neg = rewriteJoinScriptsToNative(b.negativeQuery());
            if (pos == b.positiveQuery() && neg == b.negativeQuery()) {
                return b;
            }
            BoostingQueryBuilder copy = new BoostingQueryBuilder(pos, neg).negativeBoost(b.negativeBoost());
            copy.boost(b.boost());
            if (b.queryName() != null) {
                copy.queryName(b.queryName());
            }
            return copy;
        }
        if (query instanceof DisMaxQueryBuilder d) {
            boolean changed = false;
            List<QueryBuilder> inner = new ArrayList<>();
            for (QueryBuilder q : d.innerQueries()) {
                QueryBuilder r = rewriteJoinScriptsToNative(q);
                changed |= r != q;
                inner.add(r);
            }
            if (!changed) {
                return d;
            }
            DisMaxQueryBuilder copy = new DisMaxQueryBuilder().tieBreaker(d.tieBreaker());
            inner.forEach(copy::add);
            copy.boost(d.boost());
            if (d.queryName() != null) {
                copy.queryName(d.queryName());
            }
            return copy;
        }
        return query;
    }

    private static void rewriteInPlace(List<QueryBuilder> clauses) {
        for (int i = 0; i < clauses.size(); i++) {
            QueryBuilder q = clauses.get(i);
            QueryBuilder r = rewriteJoinScriptsToNative(q);
            if (r != q) {
                clauses.set(i, r);
            }
        }
    }

    /** The {@code query} parameter of a join clause as a {@link QueryBuilder} (match_all if absent). */
    @SuppressWarnings("unchecked")
    public static QueryBuilder parseJoinQuery(Map<String, Object> params) {
        Object q = params.get(JoinClause.PARAM_QUERY);
        if (q instanceof QueryBuilder qb) {
            return qb;
        }
        if (q instanceof Map) {
            SearchSourceBuilder ssb = getSearchSourceBuilder((Map<String, Object>) q, null, null,
                    CrossIndexJoinPluginComponents.getInstance().xContentRegistry);
            return ssb.query() != null ? ssb.query() : QueryBuilders.matchAllQuery();
        }
        return QueryBuilders.matchAllQuery();
    }

    /** A {@link QueryBuilder} as the plain map a join clause's {@code query} parameter carries. */
    public static Map<String, Object> queryBuilderToMap(QueryBuilder query) {
        try (XContentBuilder builder = XContentFactory.jsonBuilder()) {
            query.toXContent(builder, ToXContent.EMPTY_PARAMS);
            return XContentHelper.convertToMap(BytesReference.bytes(builder), false, XContentType.JSON).v2();
        } catch (IOException e) {
            throw new RuntimeException("Failed to serialise query", e);
        }
    }

    public static boolean hasSourceInJoinScripts(SearchSourceBuilder source) {
        List<SortBuilder<?>> sorts = source.sorts();
        if (sorts != null) {
            for (SortBuilder<?> sort : sorts) {
                if (isScriptSort(sort) && ((ScriptSortBuilder) sort).script().getParams().containsKey("_source")) {
                    return true;
                }
            }
        }
        for (JoinClause clause : findJoinClauses(source.query())) {
            if (clause.hasSource()) {
                return true;
            }
        }
        return false;
    }

    @SuppressWarnings("unchecked")
    public static List<Map<String, Object>> invertScriptSortOrder(List<Map<String, Object>> sorts) {
        if (sorts == null) {
            return null;
        }

        List<Map<String, Object>> inverted = new ArrayList<>();

        for (Map<String, Object> m : sorts) {
            Entry<String, Object> e = m.entrySet().iterator().next();
            if (e.getValue() instanceof String) {
                inverted.add(Map.of(e.getKey(), "desc".equalsIgnoreCase((String) e.getValue()) ? "asc" : "desc"));
            } else if (e.getValue() instanceof Map) {
                Map<String, Object> m2 = new HashMap<>((Map<String, Object>) e.getValue());
                m2.put("order", "desc".equalsIgnoreCase((String) m2.get("order")) ? "asc" : "desc");
                inverted.add(Map.of(e.getKey(), m2));
            }
        }

        return inverted;
    }

    public static boolean isScriptSort(List<SortBuilder<?>> sorts) {
        if (sorts == null) {
            return false;
        }
        return sorts.stream().anyMatch(s -> isScriptSort(s));
    }

    public static boolean containsScriptSortParameter(SortBuilder<?> sort, String paramKey) {
        return isScriptSort(sort) && ((ScriptSortBuilder) sort).script().getParams().containsKey(paramKey);
    }

    public static boolean isScriptSort(SortBuilder<?> sort) {
        return isScriptSort(sort, null);
    }

    public static boolean isScriptSort(SortBuilder<?> sort, String alias) {
        if (!(sort instanceof ScriptSortBuilder)) {
            return false;
        }

        ScriptSortBuilder s = (ScriptSortBuilder) sort;

        return isScriptSort(s.script()) &&
                (alias == null || alias.equals(getScriptAlias(s.script())));
    }

    public static boolean isScriptSort(Script script) {
        return SCRIPT_LANG.equals(script.getLang()) &&
                JoinSortFactory.NAME.equals(script.getIdOrCode());
    }

    /** Whether {@code query} contains any join filter clause, script or native. */
    public static boolean isScriptJoin(QueryBuilder query) {
        return !findJoinClauses(query).isEmpty();
    }

    public static boolean isScriptJoin(ScriptQueryBuilder scriptQueryBuilder, String alias) {
        return SCRIPT_LANG.equals(scriptQueryBuilder.script().getLang()) && //
                JoinFilterFactory.NAME.equals(scriptQueryBuilder.script().getIdOrCode()) && //
                (alias == null || alias.equals(QueryUtil.getScriptAlias(scriptQueryBuilder.script())));
    }

    public static List<ScriptQueryBuilder> findScriptQueryBuilders(QueryBuilder queryBuilder) {
        List<ScriptQueryBuilder> results = new ArrayList<>();
        if (queryBuilder != null) {
            findScriptQueryBuildersRecursive(queryBuilder, results);
        }
        return results;
    }

    private static void findScriptQueryBuildersRecursive(QueryBuilder queryBuilder, List<ScriptQueryBuilder> results) {
        if (queryBuilder == null) {
            return;
        }

        if (queryBuilder instanceof ScriptQueryBuilder) {
            results.add((ScriptQueryBuilder) queryBuilder);
        }

        if (queryBuilder instanceof BoolQueryBuilder) {
            BoolQueryBuilder boolQuery = (BoolQueryBuilder) queryBuilder;
            boolQuery.must().forEach(qb -> findScriptQueryBuildersRecursive(qb, results));
            boolQuery.should().forEach(qb -> findScriptQueryBuildersRecursive(qb, results));
            boolQuery.mustNot().forEach(qb -> findScriptQueryBuildersRecursive(qb, results));
            boolQuery.filter().forEach(qb -> findScriptQueryBuildersRecursive(qb, results));
        } else if (queryBuilder instanceof BoostingQueryBuilder) {
            BoostingQueryBuilder boostingQuery = (BoostingQueryBuilder) queryBuilder;
            findScriptQueryBuildersRecursive(boostingQuery.positiveQuery(), results);
            findScriptQueryBuildersRecursive(boostingQuery.negativeQuery(), results);
        } else if (queryBuilder instanceof ConstantScoreQueryBuilder) {
            ConstantScoreQueryBuilder constantScoreQuery = (ConstantScoreQueryBuilder) queryBuilder;
            findScriptQueryBuildersRecursive(constantScoreQuery.innerQuery(), results);
        } else if (queryBuilder instanceof DisMaxQueryBuilder) {
            DisMaxQueryBuilder disMaxQuery = (DisMaxQueryBuilder) queryBuilder;
            disMaxQuery.innerQueries().forEach(qb -> findScriptQueryBuildersRecursive(qb, results));
        } else if (queryBuilder instanceof NestedQueryBuilder) {
            NestedQueryBuilder nestedQuery = (NestedQueryBuilder) queryBuilder;
            findScriptQueryBuildersRecursive(nestedQuery.query(), results);
        } else if (queryBuilder instanceof SpanNearQueryBuilder) {
            SpanNearQueryBuilder spanNearQuery = (SpanNearQueryBuilder) queryBuilder;
            spanNearQuery.clauses().forEach(clause -> findScriptQueryBuildersRecursive(clause, results));
        } else if (queryBuilder instanceof SpanNotQueryBuilder) {
            SpanNotQueryBuilder spanNotQuery = (SpanNotQueryBuilder) queryBuilder;
            findScriptQueryBuildersRecursive(spanNotQuery.includeQuery(), results);
            findScriptQueryBuildersRecursive(spanNotQuery.excludeQuery(), results);
        } else if (queryBuilder instanceof SpanOrQueryBuilder) {
            SpanOrQueryBuilder spanOrQuery = (SpanOrQueryBuilder) queryBuilder;
            spanOrQuery.clauses().forEach(clause -> findScriptQueryBuildersRecursive(clause, results));
        } else if (queryBuilder instanceof SpanWithinQueryBuilder) {
            SpanWithinQueryBuilder spanWithinQuery = (SpanWithinQueryBuilder) queryBuilder;
            findScriptQueryBuildersRecursive(spanWithinQuery.bigQuery(), results);
            findScriptQueryBuildersRecursive(spanWithinQuery.littleQuery(), results);
        }
    }

    public static String searchHitsToJson(SearchHits searchHits) throws IOException {
        XContentBuilder builder = XContentFactory.jsonBuilder();
        builder.startObject();

        if (searchHits != null) {
            if (searchHits.getTotalHits() != null) {
                builder.field("total", searchHits.getTotalHits().value);
            }

            builder.field("max_score", searchHits.getMaxScore());

            builder.startArray("hits");

            for (SearchHit hit : searchHits.getHits()) {
                hit.toXContent(builder, ToXContent.EMPTY_PARAMS);
            }

            builder.endArray();
        }

        builder.endObject();

        return Strings.toString(builder);
    }

    public static DocValueFormat[] discoverSortValueFormat(Object[] sortValues) {
        DocValueFormat[] formats = new DocValueFormat[sortValues.length];
        for (int i = 0; i < sortValues.length; i++) {
            formats[i] = DocValueFormat.RAW;
        }
        return formats;
    }
}
