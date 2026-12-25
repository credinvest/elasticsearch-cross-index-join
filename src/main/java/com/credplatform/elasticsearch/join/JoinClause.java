package com.credplatform.elasticsearch.join;

import static com.credplatform.elasticsearch.join.AbstractBaseJoinFactory.SCRIPT_LANG;

import java.util.Map;

import org.elasticsearch.index.query.QueryBuilder;
import org.elasticsearch.index.query.ScriptQueryBuilder;
import org.elasticsearch.script.Script;
import org.elasticsearch.script.ScriptType;

import com.credplatform.elasticsearch.util.QueryUtil;

/**
 * One join filter clause in a search request, whichever syntax it arrived in: the original
 * {@code script: {lang: index_query, source: join_filter, params}} or the native
 * {@code index_join: {params}} query. Both carry the same parameter map; this lets
 * the rest of the plugin stop caring which one it is looking at.
 */
public final class JoinClause {

    public static final String PARAM_ALIAS = "alias";
    public static final String PARAM_INDEX_NAME = "index_name";
    public static final String PARAM_JOIN_FIELD = "join_field";
    public static final String PARAM_PRIMARY_FIELD = "primary_field";
    public static final String PARAM_QUERY = "query";
    public static final String PARAM_OPERATION = "operation";
    public static final String PARAM_CLUSTER_COLLECT = "cluster_collect";
    public static final String PARAM_CACHE = "cache";
    public static final String PARAM_SEGMENT_CACHE = "segment_cache";
    public static final String PARAM_REQUIRE_FIELD_EXISTS = "require_field_exists";
    public static final String PARAM_SOURCE = "_source";
    /**
     * A filter clause's set must come from a preset of the request it runs in (a
     * coordinator-built filter): without one it fails rather than collecting its
     * index locally, which would answer with the wrong set. Filter clauses only: a sort clause
     * never resolves from presets, and ignores it.
     */
    public static final String PARAM_REQUIRE_PRESET = "require_preset";
    /**
     * Opt out of pruning the primary result set to the collected sort page. See
     * {@code ClusterJoinCoordinator#collectSort} and {@code SearchInterceptor#handleSortOnPrimary}.
     */
    public static final String PARAM_DISABLE_PRIMARY_FILTERING = "disable_primary_filtering";

    public final QueryBuilder builder;
    public final Map<String, Object> params;

    private JoinClause(QueryBuilder builder, Map<String, Object> params) {
        this.builder = builder;
        this.params = params;
    }

    public static JoinClause fromScript(ScriptQueryBuilder script) {
        return new JoinClause(script, script.script().getParams());
    }

    public static JoinClause fromNative(JoinQueryBuilder query) {
        return new JoinClause(query, query.params());
    }

    public boolean isNative() {
        return builder instanceof JoinQueryBuilder;
    }

    public String alias() {
        return QueryUtil.getScriptAlias(params);
    }

    public String indexName() {
        return (String) params.get(PARAM_INDEX_NAME);
    }

    public String joinField() {
        Object v = params.get(PARAM_JOIN_FIELD);
        return v != null ? v.toString() : CollectIndexContext.DEFAULT_JOIN_FIELD;
    }

    public String primaryField() {
        return QueryUtil.getScriptPrimaryJoinField(params);
    }

    public boolean isClusterCollect() {
        return Boolean.TRUE.equals(params.get(PARAM_CLUSTER_COLLECT));
    }

    /** Per-clause opt-out of the node cache; defaults to on. */
    public boolean useCache() {
        return !Boolean.FALSE.equals(params.get(PARAM_CACHE));
    }

    /**
     * Whether this join may populate the per-segment matching-docs cache.
     * {@code "cache": false} turns BOTH caches off, since it reads as "do not cache this join";
     * {@code "segment_cache": false} turns off only this one, leaving the collected-terms cache
     * in place. Neither can change a result — see {@link JoinSegmentCache} — they bound churn on
     * an index that is written often, such as the custom-field indexes.
     */
    public boolean useSegmentCache() {
        return useCache() && !Boolean.FALSE.equals(params.get(PARAM_SEGMENT_CACHE));
    }

    public boolean requireFieldExists() {
        return !Boolean.FALSE.equals(params.get(PARAM_REQUIRE_FIELD_EXISTS));
    }

    public boolean isExclude() {
        return "exclude".equals(params.get(PARAM_OPERATION));
    }

    public boolean hasSource() {
        return params.containsKey(PARAM_SOURCE);
    }

    /** Inline bitmap carried by a native clause (internal sort-filter / primary-filter use). */
    public boolean hasInlineTerms() {
        return builder instanceof JoinQueryBuilder && ((JoinQueryBuilder) builder).inlineTerms() != null;
    }

    /** The same clause as a {@link Script}, for the code paths that still speak scripts. */
    public Script toScript() {
        if (builder instanceof ScriptQueryBuilder) {
            return ((ScriptQueryBuilder) builder).script();
        }
        return new Script(ScriptType.INLINE, SCRIPT_LANG, JoinFilterFactory.NAME, params);
    }

    @Override
    public String toString() {
        return "JoinClause[" + (isNative() ? "index_join" : "join_filter") + " alias=" + alias() + " index="
                + indexName() + " join_field=" + joinField() + " primary_field=" + primaryField() + " cluster="
                + isClusterCollect() + "]";
    }
}
